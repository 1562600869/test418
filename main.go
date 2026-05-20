package main

import (
	"bytes"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"sync"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

type JobStatus string

const (
	StatusPending   JobStatus = "pending"
	StatusRunning   JobStatus = "running"
	StatusCompleted JobStatus = "completed"
	StatusFailed    JobStatus = "failed"
	StatusDead      JobStatus = "dead"
	StatusCanceled  JobStatus = "canceled"
)

type Job struct {
	ID          string      `json:"id"`
	Queue       string      `json:"queue"`
	Payload     interface{} `json:"payload"`
	CallbackURL string      `json:"callback_url"`
	Timeout     int         `json:"timeout"`
	MaxRetries  int         `json:"max_retries"`
	Retries     int         `json:"retries"`
	Status      JobStatus   `json:"status"`
	WorkerID    string      `json:"worker_id,omitempty"`
	CreatedAt   string      `json:"created_at"`
	RunAt       string      `json:"run_at"`
	StartedAt   *string     `json:"started_at,omitempty"`
	CompletedAt *string     `json:"completed_at,omitempty"`
	Error       string      `json:"error,omitempty"`
}

type Store struct {
	db   *sql.DB
	path string
}

type Queue struct {
	store *Store
	delay int
}

type WorkerPool struct {
	store     *Store
	queue     *Queue
	workers   int
	wg        sync.WaitGroup
	quit      chan struct{}
	workerIDs []string
}

type APIHandler struct {
	store *Store
	queue *Queue
}

func generateID() string {
	b := make([]byte, 16)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func NewStore(path string) (*Store, error) {
	db, err := sql.Open("sqlite3", path+"?_journal=WAL&_timeout=5000&_txlock=immediate")
	if err != nil {
		return nil, err
	}

	s := &Store{db: db, path: path}
	if err := s.init(); err != nil {
		return nil, err
	}
	if err := s.recoverRunningJobs(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Store) init() error {
	schema := `
	CREATE TABLE IF NOT EXISTS jobs (
		id TEXT PRIMARY KEY,
		queue TEXT NOT NULL,
		payload TEXT NOT NULL,
		callback_url TEXT NOT NULL,
		timeout INTEGER NOT NULL DEFAULT 30,
		max_retries INTEGER NOT NULL DEFAULT 0,
		retries INTEGER NOT NULL DEFAULT 0,
		status TEXT NOT NULL DEFAULT 'pending',
		worker_id TEXT,
		created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
		run_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
		started_at DATETIME,
		completed_at DATETIME,
		error TEXT
	);
	CREATE INDEX IF NOT EXISTS idx_jobs_status_queue_run_at ON jobs(status, queue, run_at);
	CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status);
	`
	_, err := s.db.Exec(schema)
	return err
}

func (s *Store) recoverRunningJobs() error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	rows, err := tx.Query(`
		SELECT id, retries, max_retries FROM jobs WHERE status = 'running'
	`)
	if err != nil {
		return err
	}
	defer rows.Close()

	var toPending []string
	var toDead []string

	for rows.Next() {
		var id string
		var retries, maxRetries int
		if err := rows.Scan(&id, &retries, &maxRetries); err != nil {
			return err
		}
		if retries < maxRetries {
			toPending = append(toPending, id)
		} else {
			toDead = append(toDead, id)
		}
	}

	for _, id := range toPending {
		_, err := tx.Exec(`
			UPDATE jobs SET status = 'pending', worker_id = NULL, started_at = NULL
			WHERE id = ?
		`, id)
		if err != nil {
			return err
		}
		log.Printf("Recovered job %s from running to pending", id)
	}

	for _, id := range toDead {
		_, err := tx.Exec(`
			UPDATE jobs SET status = 'dead', worker_id = NULL, completed_at = CURRENT_TIMESTAMP,
			error = 'exceeded max retries during recovery'
			WHERE id = ?
		`, id)
		if err != nil {
			return err
		}
		log.Printf("Moved job %s from running to dead letter during recovery", id)
	}

	return tx.Commit()
}

func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) Create(job *Job, delaySeconds int) error {
	payloadBytes, err := json.Marshal(job.Payload)
	if err != nil {
		return err
	}

	runAt := fmt.Sprintf("datetime('now', '+%d seconds')", delaySeconds)

	_, err = s.db.Exec(`
		INSERT INTO jobs (id, queue, payload, callback_url, timeout, max_retries, retries, status, run_at)
		VALUES (?, ?, ?, ?, ?, ?, 0, 'pending', `+runAt+`)
	`, job.ID, job.Queue, string(payloadBytes), job.CallbackURL, job.Timeout, job.MaxRetries)

	return err
}

func (s *Store) Get(id string) (*Job, bool, error) {
	row := s.db.QueryRow(`
		SELECT id, queue, payload, callback_url, timeout, max_retries, retries, status,
		       worker_id, created_at, run_at, started_at, completed_at, error
		FROM jobs WHERE id = ?
	`, id)

	job := &Job{}
	var payloadStr string
	var startedAt, completedAt, errStr, workerID sql.NullString

	err := row.Scan(&job.ID, &job.Queue, &payloadStr, &job.CallbackURL, &job.Timeout,
		&job.MaxRetries, &job.Retries, &job.Status, &workerID, &job.CreatedAt,
		&job.RunAt, &startedAt, &completedAt, &errStr)

	if err == sql.ErrNoRows {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}

	if err := json.Unmarshal([]byte(payloadStr), &job.Payload); err != nil {
		return nil, false, err
	}

	if workerID.Valid {
		job.WorkerID = workerID.String
	}
	if startedAt.Valid {
		job.StartedAt = &startedAt.String
	}
	if completedAt.Valid {
		job.CompletedAt = &completedAt.String
	}
	if errStr.Valid {
		job.Error = errStr.String
	}

	return job, true, nil
}

func (s *Store) ClaimJob(queue string, workerID string) (*Job, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	result, err := tx.Exec(`
		UPDATE jobs SET status = 'running', started_at = datetime('now'), worker_id = ?
		WHERE id = (
			SELECT id FROM jobs
			WHERE status = 'pending' AND queue = ? AND run_at <= datetime('now')
			ORDER BY created_at ASC LIMIT 1
		)
	`, workerID, queue)

	if err != nil {
		return nil, err
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return nil, err
	}
	if rowsAffected == 0 {
		return nil, nil
	}

	var jobID string
	err = tx.QueryRow(`
		SELECT id FROM jobs WHERE worker_id = ? AND status = 'running'
		ORDER BY started_at DESC LIMIT 1
	`, workerID).Scan(&jobID)

	if err != nil {
		return nil, err
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}

	job, _, err := s.Get(jobID)
	return job, err
}

func (s *Store) MarkCompleted(jobID string) error {
	_, err := s.db.Exec(`
		UPDATE jobs SET status = 'completed', completed_at = datetime('now'), error = ''
		WHERE id = ?
	`, jobID)
	return err
}

func (s *Store) MarkFailed(jobID string, errMsg string) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var retries, maxRetries int
	err = tx.QueryRow(`
		SELECT retries, max_retries FROM jobs WHERE id = ?
	`, jobID).Scan(&retries, &maxRetries)

	if err != nil {
		return err
	}

	newRetries := retries + 1

	if newRetries >= maxRetries {
		_, err = tx.Exec(`
			UPDATE jobs SET status = 'dead', retries = ?, completed_at = datetime('now'),
			error = ?, worker_id = NULL
			WHERE id = ?
		`, newRetries, errMsg, jobID)
	} else {
		delaySeconds := newRetries * 5
		_, err = tx.Exec(`
			UPDATE jobs SET status = 'pending', retries = ?, error = ?,
			worker_id = NULL, started_at = NULL,
			run_at = datetime('now', '+' || ? || ' seconds')
			WHERE id = ?
		`, newRetries, errMsg, delaySeconds, jobID)
	}

	if err != nil {
		return err
	}

	return tx.Commit()
}

func (s *Store) Cancel(jobID string) error {
	result, err := s.db.Exec(`
		UPDATE jobs SET status = 'canceled', completed_at = datetime('now')
		WHERE id = ? AND status = 'pending'
	`, jobID)

	if err != nil {
		return err
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rowsAffected == 0 {
		_, exists, err := s.Get(jobID)
		if err != nil {
			return err
		}
		if !exists {
			return fmt.Errorf("job not found")
		}
		return fmt.Errorf("only pending jobs can be canceled")
	}

	return nil
}

func (s *Store) ListDead(page, size int) ([]*Job, int, error) {
	if page < 1 {
		page = 1
	}
	if size < 1 || size > 100 {
		size = 50
	}
	offset := (page - 1) * size

	var total int
	err := s.db.QueryRow(`SELECT COUNT(*) FROM jobs WHERE status = 'dead'`).Scan(&total)
	if err != nil {
		return nil, 0, err
	}

	rows, err := s.db.Query(`
		SELECT id, queue, payload, callback_url, timeout, max_retries, retries, status,
		       worker_id, created_at, run_at, started_at, completed_at, error
		FROM jobs WHERE status = 'dead'
		ORDER BY completed_at DESC
		LIMIT ? OFFSET ?
	`, size, offset)

	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	jobs := make([]*Job, 0)
	for rows.Next() {
		job := &Job{}
		var payloadStr string
		var startedAt, completedAt, errStr, workerID sql.NullString

		err := rows.Scan(&job.ID, &job.Queue, &payloadStr, &job.CallbackURL, &job.Timeout,
			&job.MaxRetries, &job.Retries, &job.Status, &workerID, &job.CreatedAt,
			&job.RunAt, &startedAt, &completedAt, &errStr)

		if err != nil {
			return nil, 0, err
		}

		if err := json.Unmarshal([]byte(payloadStr), &job.Payload); err != nil {
			return nil, 0, err
		}

		if workerID.Valid {
			job.WorkerID = workerID.String
		}
		if startedAt.Valid {
			job.StartedAt = &startedAt.String
		}
		if completedAt.Valid {
			job.CompletedAt = &completedAt.String
		}
		if errStr.Valid {
			job.Error = errStr.String
		}

		jobs = append(jobs, job)
	}

	return jobs, total, nil
}

func NewQueue(store *Store, delay int) *Queue {
	return &Queue{
		store: store,
		delay: delay,
	}
}

func (q *Queue) Submit(job *Job) error {
	job.ID = generateID()
	return q.store.Create(job, q.delay)
}

func (q *Queue) Cancel(id string) error {
	return q.store.Cancel(id)
}

func NewWorkerPool(store *Store, queue *Queue, workers int) *WorkerPool {
	workerIDs := make([]string, workers)
	for i := 0; i < workers; i++ {
		workerIDs[i] = fmt.Sprintf("worker-%d", i)
	}
	return &WorkerPool{
		store:     store,
		queue:     queue,
		workers:   workers,
		quit:      make(chan struct{}),
		workerIDs: workerIDs,
	}
}

func (wp *WorkerPool) Start() {
	for i := 0; i < wp.workers; i++ {
		wp.wg.Add(1)
		go wp.worker(i, wp.workerIDs[i])
	}
}

func (wp *WorkerPool) Stop() {
	close(wp.quit)
	wp.wg.Wait()
}

func (wp *WorkerPool) worker(id int, workerID string) {
	defer wp.wg.Done()
	log.Printf("Worker %s started", workerID)

	queues := []string{"high", "default", "low"}

	for {
		select {
		case <-wp.quit:
			log.Printf("Worker %s stopped", workerID)
			return
		default:
			job := wp.claimJob(workerID, queues)
			if job == nil {
				time.Sleep(500 * time.Millisecond)
				continue
			}
			wp.processJob(workerID, job)
		}
	}
}

func (wp *WorkerPool) claimJob(workerID string, queues []string) *Job {
	for _, q := range queues {
		job, err := wp.store.ClaimJob(q, workerID)
		if err != nil {
			log.Printf("Worker %s error claiming job from %s queue: %v", workerID, q, err)
			continue
		}
		if job != nil {
			return job
		}
	}
	return nil
}

func (wp *WorkerPool) processJob(workerID string, job *Job) {
	log.Printf("Worker %s processing job %s (queue: %s)", workerID, job.ID, job.Queue)

	err := wp.executeJob(job)

	if err != nil {
		log.Printf("Job %s failed: %v", job.ID, err)
		if markErr := wp.store.MarkFailed(job.ID, err.Error()); markErr != nil {
			log.Printf("Error marking job %s as failed: %v", job.ID, markErr)
		}
	} else {
		log.Printf("Job %s completed successfully", job.ID)
		if markErr := wp.store.MarkCompleted(job.ID); markErr != nil {
			log.Printf("Error marking job %s as completed: %v", job.ID, markErr)
		}
	}
}

func (wp *WorkerPool) executeJob(job *Job) error {
	payloadBytes, err := json.Marshal(job.Payload)
	if err != nil {
		return err
	}

	req, err := http.NewRequest("POST", job.CallbackURL, bytes.NewBuffer(payloadBytes))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Job-ID", job.ID)
	req.Header.Set("X-Job-Queue", job.Queue)

	client := &http.Client{
		Timeout: time.Duration(job.Timeout) * time.Second,
	}

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 400 {
		return fmt.Errorf("callback failed with status %d: %s", resp.StatusCode, string(body))
	}
	return nil
}

func NewAPIHandler(store *Store, queue *Queue) *APIHandler {
	return &APIHandler{
		store: store,
		queue: queue,
	}
}

func (h *APIHandler) SubmitJob(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		Queue       string      `json:"queue"`
		Payload     interface{} `json:"payload"`
		CallbackURL string      `json:"callback_url"`
		Timeout     int         `json:"timeout"`
		MaxRetries  int         `json:"max_retries"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	if req.Queue == "" {
		req.Queue = "default"
	}
	if req.Queue != "high" && req.Queue != "default" && req.Queue != "low" {
		http.Error(w, "invalid queue, must be high, default, or low", http.StatusBadRequest)
		return
	}
	if req.CallbackURL == "" {
		http.Error(w, "callback_url is required", http.StatusBadRequest)
		return
	}
	if req.Timeout <= 0 {
		req.Timeout = 30
	}
	if req.MaxRetries < 0 {
		req.MaxRetries = 0
	}

	job := &Job{
		Queue:       req.Queue,
		Payload:     req.Payload,
		CallbackURL: req.CallbackURL,
		Timeout:     req.Timeout,
		MaxRetries:  req.MaxRetries,
	}

	if err := h.queue.Submit(job); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"id":      job.ID,
		"status":  StatusPending,
		"queue":   job.Queue,
		"created": job.CreatedAt,
	})
}

func (h *APIHandler) CancelJob(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	id := r.URL.Path[len("/jobs/"):]
	if id == "" {
		http.Error(w, "job id is required", http.StatusBadRequest)
		return
	}

	if err := h.queue.Cancel(id); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"id":      id,
		"status":  StatusCanceled,
		"message": "job canceled",
	})
}

func (h *APIHandler) ListDeadJobs(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	size, _ := strconv.Atoi(r.URL.Query().Get("size"))

	jobs, total, err := h.store.ListDead(page, size)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"data":  jobs,
		"page":  page,
		"size":  size,
		"total": total,
		"pages": (total + size - 1) / size,
	})
}

func main() {
	workers := flag.Int("workers", 1, "number of worker goroutines")
	delay := flag.Int("delay", 0, "delay in seconds before jobs become executable")
	addr := flag.String("addr", ":8080", "http server address")
	dbPath := flag.String("db", "jobs.db", "path to sqlite database file")
	flag.Parse()

	store, err := NewStore(*dbPath)
	if err != nil {
		log.Fatalf("failed to create store: %v", err)
	}
	defer store.Close()

	queue := NewQueue(store, *delay)
	handler := NewAPIHandler(store, queue)

	pool := NewWorkerPool(store, queue, *workers)
	pool.Start()
	defer pool.Stop()

	mux := http.NewServeMux()
	mux.HandleFunc("/jobs", handler.SubmitJob)
	mux.HandleFunc("/jobs/", handler.CancelJob)
	mux.HandleFunc("/jobs/dead", handler.ListDeadJobs)

	server := &http.Server{
		Addr:    *addr,
		Handler: mux,
	}

	log.Printf("Starting task queue server on %s with %d workers, delay=%ds", *addr, *workers, *delay)
	log.Printf("API endpoints:")
	log.Printf("  POST   /jobs          - Submit a new job")
	log.Printf("  DELETE /jobs/:id      - Cancel a pending job")
	log.Printf("  GET    /jobs/dead     - List dead letter jobs (with ?page=1&size=50)")

	if err := server.ListenAndServe(); err != nil {
		log.Fatalf("server error: %v", err)
	}
}

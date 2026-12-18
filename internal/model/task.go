package model

import "time"

type Task struct {
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	Topic       string    `json:"topic"`
	Status      string    `json:"status"`
	Desired     string    `json:"desired_state"`
	Version     int64     `json:"version"`
	Mode        string    `json:"mode"`
	Replicas    int       `json:"replicas"`
	Image       string    `json:"image,omitempty"`
	Limit       int64     `json:"limit,omitempty"`
	SourceTable string    `json:"source_table,omitempty"`
	ReadCount   int64     `json:"read_count"`
	LastError   string    `json:"last_error,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type CreateTaskRequest struct {
	Name        string `json:"name"`
	Topic       string `json:"topic"`
	Mode        string `json:"mode"`
	Replicas    int    `json:"replicas"`
	Image       string `json:"image"`
	Limit       int64  `json:"limit"`
	SourceTable string `json:"source_table"`
}

package snapshot

import (
	"encoding/json"
	"os"
	"sync"
	"time"
)

// UploadState tracks the last successful upload timestamp for each resource type
type UploadState struct {
	LastUpload map[string]time.Time `json:"last_upload"`
	mu         sync.RWMutex
}

// NewUploadState creates a new upload state tracker
func NewUploadState() *UploadState {
	return &UploadState{
		LastUpload: make(map[string]time.Time),
	}
}

// LoadState loads the upload state from disk
func (s *UploadState) Load(path string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}

	return json.Unmarshal(data, &s.LastUpload)
}

// Save saves the upload state to disk
func (s *UploadState) Save(path string) error {
	s.mu.RLock()
	defer s.mu.RUnlock()

	data, err := json.MarshalIndent(s.LastUpload, "", "  ")
	if err != nil {
		return err
	}

	return os.WriteFile(path, data, 0644)
}

// GetLastUpload returns the last upload time for a resource type
func (s *UploadState) GetLastUpload(resourceType string) time.Time {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.LastUpload[resourceType]
}

// UpdateLastUpload updates the last upload time for a resource type
func (s *UploadState) UpdateLastUpload(resourceType string, t time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.LastUpload[resourceType] = t
}

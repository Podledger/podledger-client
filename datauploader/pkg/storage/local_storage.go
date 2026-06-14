package storage

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/podledger/podledger/pkg/models"
)

const (
	NodesDir = "nodes"
	PodsDir  = "pods"
	PVsDir   = "pvs"
	PVCsDir  = "pvcs"
	LBsDir   = "lbs"

	// Batch write settings
	flushInterval = 30 // seconds
	batchSize     = 1000
)

// writeRequest represents a pending write operation
type writeRequest struct {
	dir  string
	uid  string
	data interface{}
}

// LocalStorage manages in-memory cache and PVC-backed storage with optimized batch writes
type LocalStorage struct {
	dataDir string

	// Separate locks per resource type to reduce contention
	nodesMu sync.RWMutex
	podsMu  sync.RWMutex
	pvsMu   sync.RWMutex
	pvcsMu  sync.RWMutex
	lbsMu   sync.RWMutex

	nodes map[string]*models.Node
	pods  map[string]*models.Pod
	pvs   map[string]*models.PersistentVolume
	pvcs  map[string]*models.PersistentVolumeClaim
	lbs   map[string]*models.LoadBalancer

	// Batch write buffer
	writeBatch chan writeRequest
	stopCh     chan struct{}
}

// NewLocalStorage creates a new local storage instance
func NewLocalStorage(dataDir string) (*LocalStorage, error) {
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create data directory: %w", err)
	}

	ls := &LocalStorage{
		dataDir:    dataDir,
		nodes:      make(map[string]*models.Node),
		pods:       make(map[string]*models.Pod),
		pvs:        make(map[string]*models.PersistentVolume),
		pvcs:       make(map[string]*models.PersistentVolumeClaim),
		lbs:        make(map[string]*models.LoadBalancer),
		writeBatch: make(chan writeRequest, batchSize),
		stopCh:     make(chan struct{}),
	}

	// Create subdirectories for each resource type
	for _, dir := range []string{NodesDir, PodsDir, PVsDir, PVCsDir, LBsDir} {
		if err := os.MkdirAll(filepath.Join(dataDir, dir), 0755); err != nil {
			return nil, fmt.Errorf("failed to create %s directory: %w", dir, err)
		}
	}

	// Load existing data from disk
	if err := ls.loadFromDisk(); err != nil {
		return nil, fmt.Errorf("failed to load existing data: %w", err)
	}

	// Start background batch writer
	go ls.batchWriter()

	return ls, nil
}

// Node operations
func (ls *LocalStorage) UpsertNode(node *models.Node) {
	ls.nodesMu.Lock()
	ls.nodes[node.UID] = node
	ls.nodesMu.Unlock()

	// Queue for batch write
	ls.queueWrite(NodesDir, node.UID, node)
}

func (ls *LocalStorage) GetNodes() []*models.Node {
	ls.nodesMu.RLock()
	defer ls.nodesMu.RUnlock()

	nodes := make([]*models.Node, 0, len(ls.nodes))
	for _, node := range ls.nodes {
		nodes = append(nodes, node)
	}
	return nodes
}

// Pod operations
func (ls *LocalStorage) UpsertPod(pod *models.Pod) {
	ls.podsMu.Lock()
	ls.pods[pod.UID] = pod
	ls.podsMu.Unlock()

	// Queue for batch write
	ls.queueWrite(PodsDir, pod.UID, pod)
}

func (ls *LocalStorage) GetPods() []*models.Pod {
	ls.podsMu.RLock()
	defer ls.podsMu.RUnlock()

	pods := make([]*models.Pod, 0, len(ls.pods))
	for _, pod := range ls.pods {
		pods = append(pods, pod)
	}
	return pods
}

// PV operations
func (ls *LocalStorage) UpsertPV(pv *models.PersistentVolume) {
	ls.pvsMu.Lock()
	ls.pvs[pv.UID] = pv
	ls.pvsMu.Unlock()

	// Queue for batch write
	ls.queueWrite(PVsDir, pv.UID, pv)
}

func (ls *LocalStorage) GetPVs() []*models.PersistentVolume {
	ls.pvsMu.RLock()
	defer ls.pvsMu.RUnlock()

	pvs := make([]*models.PersistentVolume, 0, len(ls.pvs))
	for _, pv := range ls.pvs {
		pvs = append(pvs, pv)
	}
	return pvs
}

// PVC operations
func (ls *LocalStorage) UpsertPVC(pvc *models.PersistentVolumeClaim) {
	ls.pvcsMu.Lock()
	ls.pvcs[pvc.UID] = pvc
	ls.pvcsMu.Unlock()

	// Queue for batch write
	ls.queueWrite(PVCsDir, pvc.UID, pvc)
}

func (ls *LocalStorage) GetPVCs() []*models.PersistentVolumeClaim {
	ls.pvcsMu.RLock()
	defer ls.pvcsMu.RUnlock()

	pvcs := make([]*models.PersistentVolumeClaim, 0, len(ls.pvcs))
	for _, pvc := range ls.pvcs {
		pvcs = append(pvcs, pvc)
	}
	return pvcs
}

// LoadBalancer operations
func (ls *LocalStorage) UpsertLB(lb *models.LoadBalancer) {
	ls.lbsMu.Lock()
	ls.lbs[lb.UID] = lb
	ls.lbsMu.Unlock()

	// Queue for batch write
	ls.queueWrite(LBsDir, lb.UID, lb)
}

func (ls *LocalStorage) GetLBs() []*models.LoadBalancer {
	ls.lbsMu.RLock()
	defer ls.lbsMu.RUnlock()

	lbs := make([]*models.LoadBalancer, 0, len(ls.lbs))
	for _, lb := range ls.lbs {
		lbs = append(lbs, lb)
	}
	return lbs
}

// CleanupDeleted removes objects with deletion_time set from memory and disk
func (ls *LocalStorage) CleanupDeleted() {
	// Clean nodes
	ls.nodesMu.Lock()
	for uid, node := range ls.nodes {
		if node.DeletionTime != nil {
			delete(ls.nodes, uid)
			ls.deleteResourceFile(NodesDir, uid)
		}
	}
	ls.nodesMu.Unlock()

	// Clean pods
	ls.podsMu.Lock()
	for uid, pod := range ls.pods {
		if pod.DeletionTime != nil {
			delete(ls.pods, uid)
			ls.deleteResourceFile(PodsDir, uid)
		}
	}
	ls.podsMu.Unlock()

	// Clean PVs
	ls.pvsMu.Lock()
	for uid, pv := range ls.pvs {
		if pv.DeletionTime != nil {
			delete(ls.pvs, uid)
			ls.deleteResourceFile(PVsDir, uid)
		}
	}
	ls.pvsMu.Unlock()

	// Clean PVCs
	ls.pvcsMu.Lock()
	for uid, pvc := range ls.pvcs {
		if pvc.DeletionTime != nil {
			delete(ls.pvcs, uid)
			ls.deleteResourceFile(PVCsDir, uid)
		}
	}
	ls.pvcsMu.Unlock()

	// Clean LBs
	ls.lbsMu.Lock()
	for uid, lb := range ls.lbs {
		if lb.DeletionTime != nil {
			delete(ls.lbs, uid)
			ls.deleteResourceFile(LBsDir, uid)
		}
	}
	ls.lbsMu.Unlock()
}

// writeResourceFile writes a single resource to its own JSON file
func (ls *LocalStorage) writeResourceFile(dir, uid string, data interface{}) {
	path := filepath.Join(ls.dataDir, dir, uid+".json")

	jsonData, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		// Log error but don't fail - this is best effort
		return
	}

	// Write atomically using temp file + rename
	tmpPath := path + ".tmp"
	if err := os.WriteFile(tmpPath, jsonData, 0644); err != nil {
		return
	}

	os.Rename(tmpPath, path)
}

// deleteResourceFile removes a resource file from disk
func (ls *LocalStorage) deleteResourceFile(dir, uid string) {
	path := filepath.Join(ls.dataDir, dir, uid+".json")
	os.Remove(path) // Ignore errors
}

// loadFromDisk loads existing data from JSON files
func (ls *LocalStorage) loadFromDisk() error {
	// Load nodes
	if err := ls.loadResourceDir(NodesDir, &ls.nodes); err != nil {
		return err
	}

	// Load pods
	if err := ls.loadResourceDir(PodsDir, &ls.pods); err != nil {
		return err
	}

	// Load PVs
	if err := ls.loadResourceDir(PVsDir, &ls.pvs); err != nil {
		return err
	}

	// Load PVCs
	if err := ls.loadResourceDir(PVCsDir, &ls.pvcs); err != nil {
		return err
	}

	// Load LBs
	if err := ls.loadResourceDir(LBsDir, &ls.lbs); err != nil {
		return err
	}

	return nil
}

// loadResourceDir loads all JSON files from a directory
func (ls *LocalStorage) loadResourceDir(dir string, dest interface{}) error {
	dirPath := filepath.Join(ls.dataDir, dir)

	entries, err := os.ReadDir(dirPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil // Directory doesn't exist yet, that's ok
		}
		return fmt.Errorf("failed to read %s directory: %w", dir, err)
	}

	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}

		filePath := filepath.Join(dirPath, entry.Name())
		data, err := os.ReadFile(filePath)
		if err != nil {
			continue // Skip files we can't read
		}

		// Unmarshal based on destination type
		switch d := dest.(type) {
		case *map[string]*models.Node:
			var node models.Node
			if err := json.Unmarshal(data, &node); err == nil {
				(*d)[node.UID] = &node
			}
		case *map[string]*models.Pod:
			var pod models.Pod
			if err := json.Unmarshal(data, &pod); err == nil {
				(*d)[pod.UID] = &pod
			}
		case *map[string]*models.PersistentVolume:
			var pv models.PersistentVolume
			if err := json.Unmarshal(data, &pv); err == nil {
				(*d)[pv.UID] = &pv
			}
		case *map[string]*models.PersistentVolumeClaim:
			var pvc models.PersistentVolumeClaim
			if err := json.Unmarshal(data, &pvc); err == nil {
				(*d)[pvc.UID] = &pvc
			}
		case *map[string]*models.LoadBalancer:
			var lb models.LoadBalancer
			if err := json.Unmarshal(data, &lb); err == nil {
				(*d)[lb.UID] = &lb
			}
		}
	}

	return nil
}

// GetAllResourceFiles returns paths to all resource files for snapshot
func (ls *LocalStorage) GetAllResourceFiles() map[string][]string {
	result := make(map[string][]string)

	for _, dir := range []string{NodesDir, PodsDir, PVsDir, PVCsDir, LBsDir} {
		dirPath := filepath.Join(ls.dataDir, dir)
		entries, err := os.ReadDir(dirPath)
		if err != nil {
			continue
		}

		var files []string
		for _, entry := range entries {
			if !entry.IsDir() && filepath.Ext(entry.Name()) == ".json" {
				files = append(files, filepath.Join(dirPath, entry.Name()))
			}
		}
		result[dir] = files
	}

	return result
}

// queueWrite queues a write operation for batch processing
func (ls *LocalStorage) queueWrite(dir, uid string, data interface{}) {
	select {
	case ls.writeBatch <- writeRequest{dir: dir, uid: uid, data: data}:
		// Queued successfully
	default:
		// Buffer full, write immediately to avoid blocking
		ls.writeResourceFile(dir, uid, data)
	}
}

// batchWriter runs in background and flushes writes periodically
func (ls *LocalStorage) batchWriter() {
	ticker := time.NewTicker(flushInterval * time.Second)
	defer ticker.Stop()

	batch := make(map[string]writeRequest)

	for {
		select {
		case req := <-ls.writeBatch:
			// Add to batch, using dir+uid as key to deduplicate
			key := req.dir + "/" + req.uid
			batch[key] = req

		case <-ticker.C:
			// Flush batch to disk
			ls.flushBatch(batch)
			batch = make(map[string]writeRequest)

		case <-ls.stopCh:
			// Final flush before shutdown
			ls.flushBatch(batch)
			return
		}
	}
}

// flushBatch writes all pending changes to disk
func (ls *LocalStorage) flushBatch(batch map[string]writeRequest) {
	if len(batch) == 0 {
		return
	}

	for _, req := range batch {
		ls.writeResourceFile(req.dir, req.uid, req.data)
	}
}

// Stop gracefully shuts down the storage, flushing any pending writes
func (ls *LocalStorage) Stop() {
	close(ls.stopCh)
}

// Flush forces an immediate write of all pending changes
func (ls *LocalStorage) Flush() {
	// Drain the write buffer
	batch := make(map[string]writeRequest)

	done := false
	for !done {
		select {
		case req := <-ls.writeBatch:
			key := req.dir + "/" + req.uid
			batch[key] = req
		default:
			done = true
		}
	}

	ls.flushBatch(batch)
}

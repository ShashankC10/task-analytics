package opensearch

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"runtime"

	"github.com/opensearch-project/opensearch-go/v2"
	"github.com/opensearch-project/opensearch-go/v2/opensearchapi"

	"task-analytics/internal/config"
	"task-analytics/internal/events"
)

// Store writes TaskEvents to OpenSearch and supports querying them.
type Store struct {
	client *opensearch.Client
	index  string
	logger *log.Logger
}

type SearchFilters struct {
	TaskID     *int64
	Action     string
	FromStatus string
	ToStatus   string
	Priority   string
	Limit      int
}

func NewStore(cfg config.Config, logger *log.Logger) (*Store, error) {
	client, err := opensearch.NewClient(opensearch.Config{
		Addresses: cfg.OpenSearch.Addresses,
		Username:  cfg.OpenSearch.Username,
		Password:  cfg.OpenSearch.Password,
	})
	if err != nil {
		return nil, fmt.Errorf("opensearch client: %w", err)
	}

	store := &Store{
		client: client,
		index:  cfg.OpenSearch.Index,
		logger: logger,
	}
	if err := store.ensureIndex(context.Background()); err != nil {
		return nil, fmt.Errorf("ensure index: %w", err)
	}
	return store, nil
}

// Handle allows the store to satisfy the Kafka handler interface.
func (s *Store) Handle(ctx context.Context, evt events.TaskEvent) error {
	return s.IndexEvent(ctx, evt)
}

func (s *Store) IndexEvent(ctx context.Context, evt events.TaskEvent) error {
	body, err := json.Marshal(evt)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}

	req := opensearchapi.IndexRequest{
		Index:   s.index,
		Body:    bytes.NewReader(body),
		Refresh: "false",
	}

	res, err := req.Do(ctx, s.client)
	if err != nil {
		return fmt.Errorf("index request: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode >= 300 {
		raw, _ := io.ReadAll(res.Body)
		return fmt.Errorf("index failed status=%d body=%s", res.StatusCode, string(raw))
	}
	return nil
}

func (s *Store) SearchEvents(ctx context.Context, filters SearchFilters) ([]events.TaskEvent, error) {
	body, err := buildQueryBody(filters)
	if err != nil {
		return nil, err
	}

	req := opensearchapi.SearchRequest{
		Index: []string{s.index},
		Body:  bytes.NewReader(body),
	}

	res, err := req.Do(ctx, s.client)
	if err != nil {
		return nil, fmt.Errorf("search request: %w", err)
	}
	defer res.Body.Close()

	if res.StatusCode >= 300 {
		raw, _ := io.ReadAll(res.Body)
		return nil, fmt.Errorf("search failed status=%d body=%s", res.StatusCode, string(raw))
	}

	var parsed struct {
		Hits struct {
			Hits []struct {
				Source events.TaskEvent `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	if err := json.NewDecoder(res.Body).Decode(&parsed); err != nil {
		return nil, fmt.Errorf("decode search response: %w", err)
	}

	results := make([]events.TaskEvent, 0, len(parsed.Hits.Hits))
	for _, hit := range parsed.Hits.Hits {
		results = append(results, hit.Source)
	}
	return results, nil
}

func buildQueryBody(filters SearchFilters) ([]byte, error) {
	must := make([]map[string]interface{}, 0)

	if filters.TaskID != nil {
		must = append(must, map[string]interface{}{"term": map[string]interface{}{"taskId": *filters.TaskID}})
	}
	if filters.Action != "" {
		must = append(must, map[string]interface{}{"term": map[string]interface{}{"action": filters.Action}})
	}
	if filters.FromStatus != "" {
		must = append(must, map[string]interface{}{"term": map[string]interface{}{"fromStatus": filters.FromStatus}})
	}
	if filters.ToStatus != "" {
		must = append(must, map[string]interface{}{"term": map[string]interface{}{"toStatus": filters.ToStatus}})
	}
	if filters.Priority != "" {
		must = append(must, map[string]interface{}{"term": map[string]interface{}{"priority": filters.Priority}})
	}

	limit := filters.Limit
	if limit <= 0 {
		limit = 50
	}

	query := map[string]interface{}{
		"size": limit,
		"sort": []map[string]interface{}{
			{"createdAt": map[string]string{"order": "desc"}},
		},
	}
	if len(must) > 0 {
		query["query"] = map[string]interface{}{
			"bool": map[string]interface{}{
				"must": must,
			},
		}
	}

	return json.Marshal(query)
}

func (s *Store) ensureIndex(ctx context.Context) error {
	existsReq := opensearchapi.IndicesExistsRequest{
		Index: []string{s.index},
	}
	existsRes, err := existsReq.Do(ctx, s.client)
	if err != nil {
		return fmt.Errorf("index exists: %w", err)
	}
	defer existsRes.Body.Close()

	if existsRes.StatusCode == http.StatusOK {
		return nil
	}
	if existsRes.StatusCode != http.StatusNotFound {
		raw, _ := io.ReadAll(existsRes.Body)
		return fmt.Errorf("unexpected exists status=%d body=%s", existsRes.StatusCode, string(raw))
	}

	mappingBody, err := s.loadMapping()
	if err != nil {
		return fmt.Errorf("load mapping: %w", err)
	}

	createReq := opensearchapi.IndicesCreateRequest{
		Index: s.index,
		Body:  bytes.NewReader(mappingBody),
	}
	createRes, err := createReq.Do(ctx, s.client)
	if err != nil {
		return fmt.Errorf("create index: %w", err)
	}
	defer createRes.Body.Close()

	if createRes.StatusCode >= 300 {
		raw, _ := io.ReadAll(createRes.Body)
		return fmt.Errorf("create index failed status=%d body=%s", createRes.StatusCode, string(raw))
	}
	return nil
}

func (s *Store) loadMapping() ([]byte, error) {
	// Resolve mapping path relative to the executable to avoid cwd issues.
	exe, err := os.Executable()
	if err != nil {
		return nil, fmt.Errorf("executable path: %w", err)
	}
	exeDir := filepath.Dir(exe)
	path := filepath.Join(exeDir, "opensearch", "index-mapping.json")
	body, err := os.ReadFile(path)
	if err != nil {
		// Fallback: try from project root relative to caller's cwd (useful in dev).
		devPath := filepath.Join("opensearch", "index-mapping.json")
		if devBody, devErr := os.ReadFile(devPath); devErr == nil {
			body = devBody
			path = devPath
		} else {
			return nil, fmt.Errorf("read mapping file %s: %w", path, err)
		}
	}

	// Validate JSON
	var tmp map[string]interface{}
	if err := json.Unmarshal(body, &tmp); err != nil {
		return nil, fmt.Errorf("invalid mapping JSON (%s): %w", path, err)
	}

	s.logger.Printf("using opensearch mapping file: %s (goos=%s goarch=%s)", path, runtime.GOOS, runtime.GOARCH)
	return body, nil
}

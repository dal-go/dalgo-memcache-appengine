package dalgo2memcachegae

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/dal-go/record"
	"google.golang.org/appengine/v2/memcache"
)

func TestCacheWritesPreserveLegacyJSON(t *testing.T) {
	value := struct {
		Items   []string          `json:"items"`
		Labels  map[string]string `json:"labels"`
		Enabled bool              `json:"enabled,omitempty"`
		At      time.Time         `json:"at,omitempty"`
		Raw     json.RawMessage   `json:"raw"`
	}{Raw: json.RawMessage(`{"html":"<value>"}`)}
	want, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	originalSet := memcacheSet
	t.Cleanup(func() { memcacheSet = originalSet })
	calls := 0
	memcacheSet = func(_ context.Context, item *memcache.Item) error {
		calls++
		if !bytes.Equal(item.Value, want) {
			t.Errorf("cache JSON = %s, legacy = %s", item.Value, want)
		}
		return nil
	}
	row := record.NewRecordWithData(record.NewKeyWithID("kind", "id"), &value)
	ctx := context.Background()
	if err := setRecordToCache(ctx, row, "compatibility"); err != nil {
		t.Fatal(err)
	}
	cacheable := func(*record.Key) bool { return true }
	if err := setRecordsToCache(ctx, []record.Record{row}, "compatibility", cacheable); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("cache writes = %d, want 2", calls)
	}
	tx := transaction{isCacheable: cacheable}
	tx.addRecordsForCaching(ctx, row)
	if len(tx.itemsForCaching) != 1 || !bytes.Equal(tx.itemsForCaching[0].Value, want) {
		t.Fatalf("transaction cache items = %+v, want legacy JSON", tx.itemsForCaching)
	}
}

func TestCacheReadPreservesLegacyMemberMatching(t *testing.T) {
	originalGet := memcacheGet
	t.Cleanup(func() { memcacheGet = originalGet })
	memcacheGet = func(_ context.Context, key string) (*memcache.Item, error) {
		return &memcache.Item{Key: key, Value: []byte(`{"NAME":"first","name":"last"}`)}, nil
	}
	var value sampleData
	row := record.NewRecordWithData(record.NewKeyWithID("kind", "id"), &value)
	err := getRecord(context.Background(), false, row, "compatibility", func(*record.Key) bool { return true },
		func(context.Context, record.Record) error {
			t.Fatal("valid legacy cache JSON unexpectedly fell back to the database")
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}
	if value.Name != "last" {
		t.Fatalf("Name = %q, want last", value.Name)
	}
}

package dalgo2memcachegae

import (
	"context"
	jsonv1 "encoding/json"
	"encoding/json/v2"
	"fmt"
	"slices"
	"strings"

	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/dalgo/recordset"
	dalrecord "github.com/dal-go/record"
	"github.com/dal-go/record/update"
	"google.golang.org/appengine/v2/memcache"
)

type transaction struct {
	ro dal.ReadTransaction
	rw dal.ReadwriteTransaction
	// isCacheable returns true if the key is cacheable
	isCacheable     func(key *dalrecord.Key) bool
	itemsForCaching []*memcache.Item
}

func (t *transaction) addRecordsForCaching(ctx context.Context, record ...dalrecord.Record) {
	for _, r := range record {
		if !t.isCacheable(r.Key()) {
			continue
		}
		key := r.Key()
		if value, err := json.Marshal(r.Data(), jsonv1.DefaultOptionsV1()); err != nil {
			Warningf(ctx, "failed to marshal record data for key=%s: %v", key, err)
			t.itemsForCaching = append(t.itemsForCaching, &memcache.Item{Key: key.String()})
		} else {
			t.itemsForCaching = append(t.itemsForCaching, &memcache.Item{Value: value, Key: key.String()})
		}
	}
}

func (t *transaction) ID() string {
	return t.rw.ID()
}

func (t *transaction) Options() dal.TransactionOptions {
	return t.ro.Options()
}

func (t *transaction) Get(ctx context.Context, record dalrecord.Record) error {
	return getRecord(ctx, true, record, "tx", t.isCacheable, t.ro.Get)
}

func (t *transaction) Exists(ctx context.Context, key *dalrecord.Key) (exists bool, err error) {
	return existsByKey(ctx, key, "tx", t.isCacheable, t.ro.Exists)
}

func (t *transaction) GetMulti(ctx context.Context, records []dalrecord.Record) error {
	return getMultiRecords(ctx, true, records, t.isCacheable, t.ro.GetMulti)
}

func (t *transaction) ExecuteQueryToRecordsReader(ctx context.Context, query dal.Query) (dal.RecordsReader, error) {
	return t.ro.ExecuteQueryToRecordsReader(ctx, query)
}

func (t *transaction) ExecuteQueryToRecordsetReader(ctx context.Context, query dal.Query, options ...recordset.Option) (dal.RecordsetReader, error) {
	return t.ro.ExecuteQueryToRecordsetReader(ctx, query, options...)
}

func (t *transaction) Set(ctx context.Context, record dalrecord.Record) (err error) {
	if err = t.rw.Set(ctx, record); err == nil {
		t.addRecordsForCaching(ctx, record)
	}
	return err
}

func (t *transaction) SetMulti(ctx context.Context, records []dalrecord.Record) (err error) {
	if err = t.rw.SetMulti(ctx, records); err == nil {
		t.addRecordsForCaching(ctx, records...)
	}
	return err
}

func (t *transaction) Delete(ctx context.Context, key *dalrecord.Key) (err error) {
	if err = t.rw.Delete(ctx, key); err == nil && t.isCacheable(key) {
		t.itemsForCaching = append(t.itemsForCaching, &memcache.Item{Key: key.String()})
	}
	return err
}

func (t *transaction) DeleteMulti(ctx context.Context, keys []*dalrecord.Key) (err error) {
	if err = t.rw.DeleteMulti(ctx, keys); err == nil {
		for _, key := range keys {
			if t.isCacheable(key) {
				t.itemsForCaching = append(t.itemsForCaching, &memcache.Item{Key: key.String()})
			}
		}
	}
	return err
}

func (t *transaction) Update(ctx context.Context, key *dalrecord.Key, updates []update.Update, preconditions ...dal.Precondition) (err error) {
	if err = t.rw.Update(ctx, key, updates, preconditions...); err == nil {
		t.itemsForCaching = append(t.itemsForCaching, &memcache.Item{Key: key.String()})
	}
	return err
}

func (t *transaction) UpdateRecord(ctx context.Context, record dalrecord.Record, updates []update.Update, preconditions ...dal.Precondition) (err error) {
	if err = t.rw.UpdateRecord(ctx, record, updates, preconditions...); err == nil {
		t.addRecordsForCaching(ctx, record)
	}
	return err
}

func (t *transaction) UpdateMulti(ctx context.Context, keys []*dalrecord.Key, updates []update.Update, preconditions ...dal.Precondition) (err error) {
	if err = t.rw.UpdateMulti(ctx, keys, updates, preconditions...); err == nil {
		for _, key := range keys {
			if t.isCacheable(key) {
				t.itemsForCaching = append(t.itemsForCaching, &memcache.Item{Key: key.String()})
			}
		}
	}
	return err
}

func (t *transaction) Insert(ctx context.Context, record dalrecord.Record, opts ...dal.InsertOption) (err error) {
	if err = t.rw.Insert(ctx, record, opts...); err == nil {
		t.addRecordsForCaching(ctx, record)
	}
	return
}

func (t *transaction) InsertMulti(ctx context.Context, records []dalrecord.Record, opts ...dal.InsertOption) (err error) {
	if err = t.rw.InsertMulti(ctx, records, opts...); err == nil {
		t.addRecordsForCaching(ctx, records...)
	}
	return err
}

func (t *transaction) flushItemsToCache(ctx context.Context) error {
	if len(t.itemsForCaching) == 0 {
		return nil
	}
	var appliedKeys []string

	itemsToSet := make([]*memcache.Item, 0, len(t.itemsForCaching))
	var keysToDelete []string

	// We store items to cache in reverse to make sure we apply the latest changes
	for i := len(t.itemsForCaching) - 1; i >= 0; i-- {
		item := t.itemsForCaching[i]
		if slices.Contains(appliedKeys, item.Key) {
			continue
		}
		appliedKeys = append(appliedKeys, item.Key)
		if item.Value != nil {
			itemsToSet = append(itemsToSet, item)
		} else {
			keysToDelete = append(keysToDelete, item.Key)
		}
	}
	if len(itemsToSet) > 0 {
		if err := memcacheSetMulti(ctx, itemsToSet); err != nil {
			notSetKeys := make([]string, 0, len(itemsToSet))
			for _, item := range itemsToSet {
				notSetKeys = append(notSetKeys, item.Key)
			}
			Warningf(ctx, "failed to set to memcache by %d keys=[%s]: %w", len(notSetKeys), strings.Join(notSetKeys, ","), err)
			keysToDelete = append(keysToDelete, notSetKeys...)
		}
	}
	if len(keysToDelete) > 0 {
		if len(keysToDelete) == 1 {
			if err := memcacheDelete(ctx, keysToDelete[0]); err != nil {
				return fmt.Errorf("failed to delete from memcache by key=%s: %w", keysToDelete[0], err)
			}
		} else if err := memcacheDeleteMulti(ctx, keysToDelete); err != nil {
			return fmt.Errorf("failed to delete from memcache by %d keys=[%s]: %w", len(keysToDelete), strings.Join(keysToDelete, ","), err)

		}
	}
	return nil
}

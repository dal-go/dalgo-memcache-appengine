package dalgo2memcachegae

import (
	"context"
	jsonv1 "encoding/json"
	"encoding/json/v2"

	"github.com/dal-go/record"
	"google.golang.org/appengine/v2/memcache"
	"strings"
)

func getMultiRecords(
	ctx context.Context,
	isInTransaction bool, // If in transaction, we do not get records from the cache
	records []record.Record,
	isCacheable func(key *record.Key) bool,
	getMulti func(context.Context, []record.Record) error,
) (err error) {
	if len(records) == 0 {
		return nil
	}
	keys := make([]*record.Key, len(records))
	mks := make([]string, 0, len(records))
	recordsByKey := make(map[string]record.Record, len(records))
	for i, r := range records {
		keys[i] = r.Key()
		mk := keys[i].String()
		recordsByKey[mk] = r
		if !isInTransaction && (isCacheable == nil || isCacheable(keys[i])) {
			mks = append(mks, mk)
		}
	}
	if len(mks) > 0 {
		var itemsByKey map[string]*memcache.Item
		if itemsByKey, err = memcacheGetMulti(ctx, mks); err == nil {
			for key, item := range itemsByKey {
				r := recordsByKey[key]
				r.SetError(nil)
				if err = json.Unmarshal(item.Value, r.Data(), jsonv1.DefaultOptionsV1()); err == nil {
					delete(recordsByKey, key)
					Debugf(ctx, "memcache4dalgo.getMultiRecords: hit %s", key)
				}
			}
		}
	}
	if len(recordsByKey) > 0 {
		var i int
		for _, r := range recordsByKey {
			records[i] = r
			i++
		}
		records = records[:len(recordsByKey)]
		if err = getMulti(ctx, records); err == nil {
			if err = setRecordsToCache(ctx, records, "getMultiRecords", isCacheable); err != nil {
				return err
			}
		}
	}
	return err
}

func setRecordsToCache(ctx context.Context, records []record.Record, caller string, isCacheable func(key *record.Key) bool) (err error) {
	mks := make([]string, 0, len(records))
	items := make([]*memcache.Item, 0, len(records))
	for _, r := range records {
		key := r.Key()
		if !isCacheable(key) {
			continue
		}
		mk := key.String()
		var value []byte
		if value, err = json.Marshal(r.Data(), jsonv1.DefaultOptionsV1()); err == nil {
			items = append(items, &memcache.Item{Value: value, Key: mk})
			mks = append(mks, mk)
		}
	}
	if len(items) == 1 {
		err = memcacheSet(ctx, items[0])
	} else if len(items) > 1 {
		err = memcacheSetMulti(ctx, items)
	}
	if len(mks) > 0 {
		Debugf(ctx, "memcache4dalgo.%s: %v", caller, strings.Join(mks, ", "))
	}
	return

}

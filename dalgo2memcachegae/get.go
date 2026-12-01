package dalgo2memcachegae

import (
	"context"
	jsonv1 "encoding/json"
	"encoding/json/v2"
	"errors"
	"fmt"

	dalrecord "github.com/dal-go/record"
	"google.golang.org/appengine/v2/memcache"
	"time"
)

func existsByKey(
	ctx context.Context,
	key *dalrecord.Key,
	caller string,
	isCacheable func(key *dalrecord.Key) bool,
	existsFunc func(ctx context.Context, key *dalrecord.Key) (exists bool, err error),
) (exists bool, err error) {
	if !isCacheable(key) { // If the record is not cacheable, we just get it from the database
		return existsFunc(ctx, key)
	}
	mk := key.String()
	started := time.Now()
	debugf := func(ctx context.Context, format string, args ...any) {
		Debugf(ctx, "memcache4dalgo.existsByKey("+caller+"): "+format, args...)
	}
	var item *memcache.Item
	if item, err = memcacheGet(ctx, mk); err == nil {
		return len(item.Value) >= 0, nil
	} else if errors.Is(err, memcache.ErrCacheMiss) {
		debugf(ctx, "cache miss on key=%s returned in %v", mk, time.Since(started))
	} else {
		// Ignore the error and get the record from the database
		Warningf(ctx, "memcache.Get(key=%s) returned error in %v: %v", mk, time.Since(started), err)
	}
	return existsFunc(ctx, key)
}

func getRecord(
	ctx context.Context,
	isInTransaction bool, // If in transaction, we do not get records from the cache
	record dalrecord.Record,
	caller string,
	isCacheable func(key *dalrecord.Key) bool,
	get func(ctx context.Context, record dalrecord.Record) error,
) (err error) {
	key := record.Key()
	if !isCacheable(key) { // If the record is not cacheable, we just get it from the database
		return get(ctx, record)
	}
	mk := key.String()
	started := time.Now()
	debugf := func(ctx context.Context, format string, args ...any) {
		Debugf(ctx, "memcache4dalgo.getRecord("+caller+"): "+format, args...)
	}
	if !isInTransaction {
		var item *memcache.Item
		if item, err = memcacheGet(ctx, mk); err == nil {
			record.SetError(nil) // We must indicate we are going to access data for unmarshalling
			if err = json.Unmarshal(item.Value, record.Data(), jsonv1.DefaultOptionsV1()); err == nil {
				debugf(ctx, "cache hit on key=%s returned in %v", mk, time.Since(started))
				return // No need t get the record from the database
			} else { // Ignore the error and try to get the record from the database
				debugf(ctx, "failed to unmarshal value from memcache, key=%s: %v", mk, err)
			}
		} else if errors.Is(err, memcache.ErrCacheMiss) {
			debugf(ctx, "cache miss on key=%s returned in %v", mk, time.Since(started))
		} else {
			// Ignore the error and get the record from the database
			Warningf(ctx, "memcache.Get(key=%s) returned error in %v: %v", mk, time.Since(started), err)
		}
	}
	if err = get(ctx, record); err == nil && isCacheable(key) {
		if err = setRecordToCache(ctx, record, fmt.Sprintf("getRecord(%s)", caller)); err != nil {
			Warningf(ctx, "failed to set record to cache with key=%s: %v", mk, err)
			err = nil
		}
	}
	return
}

func setRecordToCache(ctx context.Context, record dalrecord.Record, caller string) error {
	value, err := json.Marshal(record.Data(), jsonv1.DefaultOptionsV1())
	if err != nil {
		return err
	}
	mk := record.Key().String()
	if err = memcacheSet(ctx, &memcache.Item{Value: value, Key: mk}); err != nil {
		return err
	}
	Debugf(ctx, "memcache4dalgo.%s: set record to cache with key=%s", caller, mk)
	return nil
}

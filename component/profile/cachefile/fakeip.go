package cachefile

import (
	"bytes"
	"net/netip"

	"github.com/metacubex/mihomo/log"

	"github.com/metacubex/bbolt"
)

type FakeIpWriteOpKind uint8

const (
	FakeIpOpPutHost FakeIpWriteOpKind = iota + 1
	FakeIpOpPutIP
	FakeIpOpDeleteHost
	FakeIpOpDeleteIP
	FakeIpOpFlush
)

type FakeIpWriteOp struct {
	Kind FakeIpWriteOpKind
	Host string
	IP   netip.Addr
}

type FakeIpStore struct {
	*CacheFile
	bucketName []byte
}

func (c *CacheFile) FakeIpStore() *FakeIpStore {
	return &FakeIpStore{c, bucketFakeip}
}

func (c *CacheFile) FakeIpStore6() *FakeIpStore {
	return &FakeIpStore{c, bucketFakeip6}
}

// LoadAll scans the entire bucket in a single read-only bbolt transaction.
// Slices passed to fn are only valid during the callback.
func (c *FakeIpStore) LoadAll(fn func(key, val []byte)) {
	if c.DB == nil || fn == nil {
		return
	}
	_ = c.DB.View(func(t *bbolt.Tx) error {
		bucket := t.Bucket(c.bucketName)
		if bucket == nil {
			return nil
		}
		cursor := bucket.Cursor()
		for k, v := cursor.First(); k != nil; k, v = cursor.Next() {
			fn(k, v)
		}
		return nil
	})
}

// ApplyBatch executes all queued Fake-IP mutations atomically in a single bbolt.Update transaction.
func (c *FakeIpStore) ApplyBatch(ops []FakeIpWriteOp) error {
	if c.DB == nil || len(ops) == 0 {
		return nil
	}
	err := c.DB.Update(func(t *bbolt.Tx) error {
		bucket := t.Bucket(c.bucketName)
		ensureBucket := func() (*bbolt.Bucket, error) {
			if bucket != nil {
				return bucket, nil
			}
			var createErr error
			bucket, createErr = t.CreateBucketIfNotExists(c.bucketName)
			return bucket, createErr
		}
		for _, op := range ops {
			switch op.Kind {
			case FakeIpOpFlush:
				if bucket != nil {
					if delErr := t.DeleteBucket(c.bucketName); delErr != nil {
						return delErr
					}
					bucket = nil
				}
			case FakeIpOpPutHost:
				b, bErr := ensureBucket()
				if bErr != nil {
					return bErr
				}
				if putErr := b.Put([]byte(op.Host), op.IP.AsSlice()); putErr != nil {
					return putErr
				}
			case FakeIpOpPutIP:
				b, bErr := ensureBucket()
				if bErr != nil {
					return bErr
				}
				if putErr := b.Put(op.IP.AsSlice(), []byte(op.Host)); putErr != nil {
					return putErr
				}
			case FakeIpOpDeleteHost:
				if bucket != nil {
					if delErr := bucket.Delete([]byte(op.Host)); delErr != nil {
						return delErr
					}
				}
			case FakeIpOpDeleteIP:
				if bucket != nil {
					addr := op.IP.AsSlice()
					host := bytes.Clone(bucket.Get(addr))
					if delErr := bucket.Delete(addr); delErr != nil {
						return delErr
					}
					if len(host) > 0 && bytes.Equal(bucket.Get(host), addr) {
						if delErr := bucket.Delete(host); delErr != nil {
							return delErr
						}
					}
				}
			}
		}
		return nil
	})
	if err != nil {
		log.Warnln("[CacheFile] 批量写入 Fake-IP 缓存到 %s 失败: %s", c.DB.Path(), err.Error())
	}
	return err
}

func (c *FakeIpStore) GetByHost(host string) (ip netip.Addr, exist bool) {
	if c.DB == nil {
		return
	}
	c.DB.View(func(t *bbolt.Tx) error {
		if bucket := t.Bucket(c.bucketName); bucket != nil {
			if v := bucket.Get([]byte(host)); v != nil {
				ip, exist = netip.AddrFromSlice(v)
			}
		}
		return nil
	})
	return
}

func (c *FakeIpStore) PutByHost(host string, ip netip.Addr) {
	if c.DB == nil {
		return
	}
	err := c.DB.Batch(func(t *bbolt.Tx) error {
		bucket, err := t.CreateBucketIfNotExists(c.bucketName)
		if err != nil {
			return err
		}
		return bucket.Put([]byte(host), ip.AsSlice())
	})
	if err != nil {
		log.Warnln("[CacheFile] 写入缓存到 %s 失败: %s", c.DB.Path(), err.Error())
	}
}

func (c *FakeIpStore) GetByIP(ip netip.Addr) (host string, exist bool) {
	if c.DB == nil {
		return
	}
	c.DB.View(func(t *bbolt.Tx) error {
		if bucket := t.Bucket(c.bucketName); bucket != nil {
			if v := bucket.Get(ip.AsSlice()); v != nil {
				host, exist = string(v), true
			}
		}
		return nil
	})
	return
}

func (c *FakeIpStore) PutByIP(ip netip.Addr, host string) {
	if c.DB == nil {
		return
	}
	err := c.DB.Batch(func(t *bbolt.Tx) error {
		bucket, err := t.CreateBucketIfNotExists(c.bucketName)
		if err != nil {
			return err
		}
		return bucket.Put(ip.AsSlice(), []byte(host))
	})
	if err != nil {
		log.Warnln("[CacheFile] 写入缓存到 %s 失败: %s", c.DB.Path(), err.Error())
	}
}

func (c *FakeIpStore) DeleteByHost(host string) {
	if c.DB == nil {
		return
	}
	err := c.DB.Batch(func(t *bbolt.Tx) error {
		bucket := t.Bucket(c.bucketName)
		if bucket == nil {
			return nil
		}
		return bucket.Delete([]byte(host))
	})
	if err != nil {
		log.Warnln("[CacheFile] 删除 Fake-IP 主机映射失败: %s", err.Error())
	}
}

func (c *FakeIpStore) DelByIP(ip netip.Addr) {
	if c.DB == nil {
		return
	}

	addr := ip.AsSlice()
	err := c.DB.Batch(func(t *bbolt.Tx) error {
		bucket, err := t.CreateBucketIfNotExists(c.bucketName)
		if err != nil {
			return err
		}
		host := bucket.Get(addr)
		err = bucket.Delete(addr)
		if len(host) > 0 {
			if err = bucket.Delete(host); err != nil {
				return err
			}
		}
		return err
	})
	if err != nil {
		log.Warnln("[CacheFile] 写入缓存到 %s 失败: %s", c.DB.Path(), err.Error())
	}
}

func (c *FakeIpStore) FlushFakeIP() error {
	if c.DB == nil {
		return nil
	}
	err := c.DB.Batch(func(t *bbolt.Tx) error {
		bucket := t.Bucket(c.bucketName)
		if bucket == nil {
			return nil
		}
		return t.DeleteBucket(c.bucketName)
	})
	return err
}

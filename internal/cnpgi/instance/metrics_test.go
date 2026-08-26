package instance

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/operasoftware/cnpg-plugin-pgbackrest/internal/pgbackrest/catalog"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("getRecoveryWindow", func() {
	It("returns error for nil catalog", func() {
		_, _, err := getRecoveryWindow(nil)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(Equal("no backups found"))
	})

	It("returns error for empty catalog", func() {
		c := &catalog.Catalog{}
		_, _, err := getRecoveryWindow(c)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(Equal("no backups found"))
	})

	It("returns correct timestamps for a single completed backup", func() {
		c := &catalog.Catalog{
			Backups: []catalog.PgbackrestBackup{
				{
					Time: catalog.PgbackrestBackupTime{Start: 1000, Stop: 2000},
					WAL:  catalog.PgbackrestBackupWALArchive{Start: "000000010000000000000001", Stop: "000000010000000000000002"},
				},
			},
		}
		first, last, err := getRecoveryWindow(c)
		Expect(err).NotTo(HaveOccurred())
		Expect(first).To(Equal(int64(2000)))
		Expect(last).To(Equal(int64(2000)))
	})

	It("returns first recoverability from first backup and last from last backup", func() {
		c := &catalog.Catalog{
			Backups: []catalog.PgbackrestBackup{
				{
					Time: catalog.PgbackrestBackupTime{Start: 1000, Stop: 2000},
					WAL:  catalog.PgbackrestBackupWALArchive{Start: "000000010000000000000001", Stop: "000000010000000000000002"},
				},
				{
					Time: catalog.PgbackrestBackupTime{Start: 3000, Stop: 4000},
					WAL:  catalog.PgbackrestBackupWALArchive{Start: "000000010000000000000003", Stop: "000000010000000000000004"},
				},
				{
					Time: catalog.PgbackrestBackupTime{Start: 5000, Stop: 6000},
					WAL:  catalog.PgbackrestBackupWALArchive{Start: "000000010000000000000005", Stop: "000000010000000000000006"},
				},
			},
		}
		first, last, err := getRecoveryWindow(c)
		Expect(err).NotTo(HaveOccurred())
		Expect(first).To(Equal(int64(2000)))
		Expect(last).To(Equal(int64(6000)))
	})

	It("skips errored backups with Start=0", func() {
		c := &catalog.Catalog{
			Backups: []catalog.PgbackrestBackup{
				{
					Time: catalog.PgbackrestBackupTime{Start: 0, Stop: 500},
					WAL:  catalog.PgbackrestBackupWALArchive{Start: "000000010000000000000001", Stop: "000000010000000000000002"},
				},
				{
					Time: catalog.PgbackrestBackupTime{Start: 1000, Stop: 2000},
					WAL:  catalog.PgbackrestBackupWALArchive{Start: "000000010000000000000003", Stop: "000000010000000000000004"},
				},
			},
		}
		first, last, err := getRecoveryWindow(c)
		Expect(err).NotTo(HaveOccurred())
		Expect(first).To(Equal(int64(2000)))
		Expect(last).To(Equal(int64(2000)))
	})

	It("skips errored backups with Stop=0", func() {
		c := &catalog.Catalog{
			Backups: []catalog.PgbackrestBackup{
				{
					Time: catalog.PgbackrestBackupTime{Start: 1000, Stop: 0},
					WAL:  catalog.PgbackrestBackupWALArchive{Start: "000000010000000000000001", Stop: "000000010000000000000002"},
				},
				{
					Time: catalog.PgbackrestBackupTime{Start: 3000, Stop: 4000},
					WAL:  catalog.PgbackrestBackupWALArchive{Start: "000000010000000000000003", Stop: "000000010000000000000004"},
				},
			},
		}
		first, last, err := getRecoveryWindow(c)
		Expect(err).NotTo(HaveOccurred())
		Expect(first).To(Equal(int64(4000)))
		Expect(last).To(Equal(int64(4000)))
	})

	It("returns error when all backups are errored", func() {
		c := &catalog.Catalog{
			Backups: []catalog.PgbackrestBackup{
				{
					Time: catalog.PgbackrestBackupTime{Start: 0, Stop: 0},
					WAL:  catalog.PgbackrestBackupWALArchive{Start: "000000010000000000000001", Stop: "000000010000000000000002"},
				},
				{
					Time: catalog.PgbackrestBackupTime{Start: 1000, Stop: 0},
					WAL:  catalog.PgbackrestBackupWALArchive{Start: "000000010000000000000003", Stop: "000000010000000000000004"},
				},
			},
		}
		_, _, err := getRecoveryWindow(c)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(Equal("no successful backups found"))
	})
})

var _ = Describe("catalogCache", func() {
	var cache *catalogCache

	BeforeEach(func() {
		cache = &catalogCache{ttl: time.Hour, entries: make(map[string]*cacheEntry)}
	})

	It("only refreshes once while the entry is fresh", func() {
		calls := 0
		refresh := func(_ context.Context) (recoveryWindow, error) {
			calls++
			return recoveryWindow{lastAvailableBackup: 2000, collectedAt: time.Unix(2000, 0)}, nil
		}

		for range 5 {
			window, ok, err := cache.get(context.Background(), "key", refresh)
			Expect(err).NotTo(HaveOccurred())
			Expect(ok).To(BeTrue())
			Expect(window.lastAvailableBackup).To(Equal(int64(2000)))
		}
		Expect(calls).To(Equal(1))
	})

	It("refreshes again once the entry expired", func() {
		cache.ttl = time.Nanosecond
		calls := 0
		refresh := func(_ context.Context) (recoveryWindow, error) {
			calls++
			return recoveryWindow{lastAvailableBackup: int64(calls)}, nil
		}

		_, _, err := cache.get(context.Background(), "key", refresh)
		Expect(err).NotTo(HaveOccurred())
		time.Sleep(time.Millisecond)
		window, _, err := cache.get(context.Background(), "key", refresh)
		Expect(err).NotTo(HaveOccurred())
		Expect(window.lastAvailableBackup).To(Equal(int64(2)))
		Expect(calls).To(Equal(2))
	})

	It("keeps entries of different keys apart", func() {
		refresh := func(value int64) func(context.Context) (recoveryWindow, error) {
			return func(_ context.Context) (recoveryWindow, error) {
				return recoveryWindow{lastAvailableBackup: value}, nil
			}
		}

		first, _, err := cache.get(context.Background(), "a", refresh(1))
		Expect(err).NotTo(HaveOccurred())
		second, _, err := cache.get(context.Background(), "b", refresh(2))
		Expect(err).NotTo(HaveOccurred())
		Expect(first.lastAvailableBackup).To(Equal(int64(1)))
		Expect(second.lastAvailableBackup).To(Equal(int64(2)))
	})

	It("reports the error and no window when nothing was ever collected", func() {
		window, ok, err := cache.get(context.Background(), "key",
			func(_ context.Context) (recoveryWindow, error) {
				return recoveryWindow{}, errors.New("object store unreachable")
			})
		Expect(err).To(MatchError("object store unreachable"))
		Expect(ok).To(BeFalse())
		Expect(window).To(Equal(recoveryWindow{}))
	})

	It("serves the last known good window alongside the error", func() {
		cache.ttl = time.Nanosecond
		_, _, err := cache.get(context.Background(), "key",
			func(_ context.Context) (recoveryWindow, error) {
				return recoveryWindow{lastAvailableBackup: 2000}, nil
			})
		Expect(err).NotTo(HaveOccurred())
		time.Sleep(time.Millisecond)

		window, ok, err := cache.get(context.Background(), "key",
			func(_ context.Context) (recoveryWindow, error) {
				return recoveryWindow{}, errors.New("object store unreachable")
			})
		Expect(err).To(MatchError("object store unreachable"))
		Expect(ok).To(BeTrue())
		Expect(window.lastAvailableBackup).To(Equal(int64(2000)))
	})

	It("collapses concurrent refreshes into a single call", func() {
		var calls atomic.Int32
		refresh := func(_ context.Context) (recoveryWindow, error) {
			calls.Add(1)
			time.Sleep(10 * time.Millisecond)
			return recoveryWindow{lastAvailableBackup: 2000}, nil
		}

		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer GinkgoRecover()
				_, ok, err := cache.get(context.Background(), "key", refresh)
				Expect(err).NotTo(HaveOccurred())
				Expect(ok).To(BeTrue())
			}()
		}
		wg.Wait()

		Expect(calls.Load()).To(Equal(int32(1)))
	})
})

var _ = Describe("durationFromEnv", func() {
	const name = "PGBACKREST_METRICS_TEST_DURATION"

	AfterEach(func() {
		Expect(os.Unsetenv(name)).To(Succeed())
	})

	It("falls back when unset", func() {
		Expect(durationFromEnv(context.Background(), name, time.Minute)).To(Equal(time.Minute))
	})

	It("parses a valid duration", func() {
		Expect(os.Setenv(name, "90s")).To(Succeed())
		Expect(durationFromEnv(context.Background(), name, time.Minute)).To(Equal(90 * time.Second))
	})

	It("falls back on an unparsable value", func() {
		Expect(os.Setenv(name, "not-a-duration")).To(Succeed())
		Expect(durationFromEnv(context.Background(), name, time.Minute)).To(Equal(time.Minute))
	})

	It("falls back on a non-positive value", func() {
		Expect(os.Setenv(name, "0s")).To(Succeed())
		Expect(durationFromEnv(context.Background(), name, time.Minute)).To(Equal(time.Minute))
	})
})

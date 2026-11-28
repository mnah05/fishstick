package schedule

import (
	"testing"
	"time"
)

func FuzzNextCronReturnsFutureUTC(f *testing.F) {
	start := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC).Unix()
	span := uint64(time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC).Unix() - start)
	for _, seed := range []struct {
		zone uint8
		at   time.Time
	}{
		{zone: 0, at: time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)},
		{zone: 1, at: time.Date(2024, 3, 10, 6, 59, 59, 999_999_999, time.UTC)},
		{zone: 2, at: time.Date(2024, 11, 3, 5, 59, 59, 123_456_789, time.UTC)},
	} {
		f.Add(seed.zone, uint64(seed.at.Unix()-start), uint32(seed.at.Nanosecond()))
	}

	f.Fuzz(func(t *testing.T, zoneIndex uint8, stamp uint64, nanos uint32) {
		zones := [...]string{"UTC", "America/New_York", "Asia/Kolkata", "Europe/Berlin"}
		now := time.Unix(start+int64(stamp%span), int64(nanos%1_000_000_000))

		next, err := NextCron("*/5 * * * *", zones[int(zoneIndex)%len(zones)], now)
		if err != nil {
			t.Fatal(err)
		}
		if !next.After(now) {
			t.Fatalf("next cron tick %s is not after %s", next, now)
		}
		if next.Location() != time.UTC {
			t.Fatalf("next cron tick location = %s, want UTC", next.Location())
		}
	})
}

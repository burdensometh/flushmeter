package sample

import (
	"sort"
	"time"
)

var cutoffs = [...]int64{
	100, 250, 500, 1000, 2000, 4000, 6000, 8000, 10000, 15000, 20000, 25000, 30000,
	40000, 50000, 60000, 80000, 100000, 125000, 150000, 175000, 200000, 250000,
	300000, 350000, 400000, 500000, 600000, 750000, 900000, 1000000, 1250000,
	1500000, 2000000, 3000000, 5000000, 10000000, 20000000,
}

const histogramBuckets = len(cutoffs) + 1

type histogram struct {
	bins  [histogramBuckets]uint64
	count uint64
	max   int64
}

func (h *histogram) add(lag time.Duration) {
	micros := max(int64(0), lag.Microseconds())
	position := sort.Search(len(cutoffs), func(i int) bool { return cutoffs[i] >= micros })
	h.bins[position]++
	h.count++
	h.max = max(h.max, micros)
}

type Distribution struct {
	Samples   uint64   `json:"samples"`
	P50Upper  int64    `json:"p50_us_upper"`
	P95Upper  int64    `json:"p95_us_upper"`
	P99Upper  int64    `json:"p99_us_upper"`
	Max       int64    `json:"max_us"`
	Histogram []Bucket `json:"histogram,omitempty"`
}

type Bucket struct {
	Max      int64  `json:"le_us,omitempty"`
	Count    uint64 `json:"count"`
	Overflow bool   `json:"overflow,omitempty"`
}

func (h histogram) report(detail bool) Distribution {
	view := Distribution{
		Samples: h.count, P50Upper: h.percentile(50), P95Upper: h.percentile(95),
		P99Upper: h.percentile(99), Max: h.max,
	}
	if detail {
		for index, count := range h.bins {
			if count == 0 {
				continue
			}
			if index < len(cutoffs) {
				view.Histogram = append(view.Histogram, Bucket{Max: cutoffs[index], Count: count})
			} else {
				view.Histogram = append(view.Histogram, Bucket{Count: count, Overflow: true})
			}
		}
	}
	return view
}

func (h histogram) percentile(p uint64) int64 {
	if h.count == 0 {
		return 0
	}
	whole, remainder := h.count/100, h.count%100
	rank := whole*p + (remainder*p+99)/100
	var seen uint64
	for index, count := range h.bins {
		seen += count
		if seen >= rank {
			if index == len(cutoffs) {
				return h.max
			}
			return min(cutoffs[index], h.max)
		}
	}
	return 0
}

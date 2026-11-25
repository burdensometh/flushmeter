//go:build linux

package sample

import (
	"bufio"
	"errors"
	"io"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"flushmeter/internal/policy"
)

type ProcessIO struct {
	CharsRead           uint64 `json:"rchar"`
	CharsWritten        uint64 `json:"wchar"`
	ReadCalls           uint64 `json:"syscr"`
	WriteCalls          uint64 `json:"syscw"`
	StorageBytesRead    uint64 `json:"read_bytes"`
	StorageBytesWritten uint64 `json:"write_bytes"`
}

type ProcessUsage struct {
	UserUS              int64 `json:"user_us"`
	SystemUS            int64 `json:"system_us"`
	PeakRSSKiB          int64 `json:"peak_rss_kib"`
	MinorFaults         int64 `json:"minor_faults"`
	MajorFaults         int64 `json:"major_faults"`
	BlockInputs         int64 `json:"block_inputs"`
	BlockOutputs        int64 `json:"block_outputs"`
	VoluntarySwitches   int64 `json:"voluntary_switches"`
	InvoluntarySwitches int64 `json:"involuntary_switches"`
}

type ProcessReport struct {
	PID         int           `json:"pid"`
	At          time.Time     `json:"at"`
	AgeMS       int64         `json:"age_ms"`
	Goroutines  int           `json:"goroutines"`
	Build       string        `json:"go_version"`
	Usage       *ProcessUsage `json:"usage,omitempty"`
	ProcIO      *ProcessIO    `json:"process_io,omitempty"`
	Unavailable []string      `json:"unavailable,omitempty"`
}

func registerProcess(mux *http.ServeMux, started time.Time, now func() time.Time) {
	mux.HandleFunc("/runtime/process", func(w http.ResponseWriter, r *http.Request) {
		if !getOnly(w, r) {
			return
		}
		policy.WriteJSON(w, http.StatusOK, readProcess(now(), started))
	})
}

func readProcess(now, started time.Time) ProcessReport {
	report := ProcessReport{
		PID: os.Getpid(), At: now, AgeMS: now.Sub(started).Milliseconds(),
		Goroutines: runtime.NumGoroutine(), Build: runtime.Version(),
	}
	if usage, err := ownUsage(); err == nil {
		report.Usage = &usage
	} else {
		report.Unavailable = append(report.Unavailable, "rusage_self")
	}
	if counters, err := ownIO(); err == nil {
		report.ProcIO = &counters
	} else {
		report.Unavailable = append(report.Unavailable, "proc_self_io")
	}
	return report
}

func ownUsage() (ProcessUsage, error) {
	var value syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &value); err != nil {
		return ProcessUsage{}, err
	}
	return ProcessUsage{
		UserUS: value.Utime.Nano() / 1000, SystemUS: value.Stime.Nano() / 1000,
		PeakRSSKiB: int64(value.Maxrss), MinorFaults: int64(value.Minflt), MajorFaults: int64(value.Majflt),
		BlockInputs: int64(value.Inblock), BlockOutputs: int64(value.Oublock),
		VoluntarySwitches: int64(value.Nvcsw), InvoluntarySwitches: int64(value.Nivcsw),
	}, nil
}

func ownIO() (ProcessIO, error) {
	file, err := os.Open("/proc/self/io")
	if err != nil {
		return ProcessIO{}, err
	}
	defer file.Close()
	return parseProcessIO(io.LimitReader(file, 4096))
}

func parseProcessIO(reader io.Reader) (ProcessIO, error) {
	var counters ProcessIO
	remaining := map[string]*uint64{
		"rchar": &counters.CharsRead, "wchar": &counters.CharsWritten,
		"syscr": &counters.ReadCalls, "syscw": &counters.WriteCalls,
		"read_bytes": &counters.StorageBytesRead, "write_bytes": &counters.StorageBytesWritten,
	}
	lines := bufio.NewScanner(reader)
	for lines.Scan() {
		name, rest, ok := strings.Cut(lines.Text(), ":")
		target := remaining[name]
		if !ok || target == nil {
			continue
		}
		value, err := strconv.ParseUint(strings.TrimSpace(rest), 10, 64)
		if err != nil {
			return ProcessIO{}, err
		}
		*target = value
		delete(remaining, name)
	}
	if err := lines.Err(); err != nil {
		return ProcessIO{}, err
	}
	if len(remaining) > 0 {
		return ProcessIO{}, errors.New("one or more process counters were absent")
	}
	return counters, nil
}

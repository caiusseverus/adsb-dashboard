package main

// Pacing and the local log shared by the radar search (site_fit_families.go).

import (
	"encoding/json"
	"os"
	"time"
)

const (
	siteFitPoll        = 5 * time.Second
	siteFitIdleFactor  = 3 // idle after a fit, as a multiple of its duration
	siteFitMaxLogBytes = 10 << 20
)

// appendJSONLine appends one record to the log, rotating it at the size limit.
func appendJSONLine(path string, record any) error {
	if info, err := os.Stat(path); err == nil && info.Size() >= siteFitMaxLogBytes {
		if err := os.Rename(path, path+".1"); err != nil {
			return err
		}
	}
	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	encodeErr := json.NewEncoder(file).Encode(record)
	closeErr := file.Close()
	if encodeErr != nil {
		return encodeErr
	}
	return closeErr
}

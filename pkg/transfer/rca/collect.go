// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package rca

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"slices"
	"time"

	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
)

// requestTimeout bounds the one request made for a pod. Tests shorten it.
var requestTimeout = 15 * time.Second

// The statuses of a pod.
const (
	statusObserved  = "observed"
	statusNoSamples = "no_samples"
	statusOverLimit = "over_limit"
	statusAmbiguous = "ambiguous"
	statusFailed    = "failed"
)

// Metrics are the settings of a metric window collection.
type Metrics struct {
	Start, End time.Time
	Proxy      *url.URL
	Tool       string
	Output     string
	Pods       []string
	MaxBytes   int64
}

// podResult is the entry of one pod.
type podResult struct {
	Observations *observations `json:"observations,omitempty"`
	Pod          string        `json:"pod"`
	Status       string        `json:"status"`
	Reason       string        `json:"reason,omitempty"`
	RequestedAt  string        `json:"requestedAt"`
	AnsweredAt   string        `json:"answeredAt"`
	First        string        `json:"first,omitempty"`
	Last         string        `json:"last,omitempty"`
	CutFrom      string        `json:"cutFrom,omitempty"`
	Rows         int           `json:"rows"`
}

// observations are hints about the scrapes, from every returned sample of a pod.
type observations struct {
	MedianInterval string `json:"medianInterval"`
	Gaps           []gap  `json:"gaps"`
}

type gap struct {
	Start string `json:"start"`
	End   string `json:"end"`
}

// CollectMetrics saves the metric windows of the pods into the export folder m.Output. It never
// returns nil: the API cannot prove a window complete, so a saved entry ends with
// exitcode.ExitIncomplete.
func CollectMetrics(ctx context.Context, m Metrics, log io.Writer) (err error) {
	started := time.Now()
	f, err := openFolder(m.Output, log)
	if err != nil {
		return exitcode.Exit(exitcode.ExitPreflight, "%w", err)
	}
	defer f.close()
	out := &samplesFile{dir: f.dir, left: m.MaxBytes}
	defer out.discard()

	var pods []podResult
	unreachable := 0
	for _, pod := range m.Pods {
		p, podErr := collectPod(ctx, m, pod, out)
		if p.Reason == reasonUnreachable {
			unreachable++
		}
		if ctx.Err() != nil {
			if unreachable == len(pods)+1 && errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return exitcode.Exit(exitcode.ExitPreflight, "the FODC proxy cannot be reached within --timeout")
			}
			return stopped(ctx)
		}
		var write *writeError
		if errors.As(podErr, &write) {
			return exitcode.Exit(exitcode.ExitRuntime, "%w", podErr)
		}
		line := fmt.Sprintf("pod %s: %s, %d rows", pod, p.Status, p.Rows)
		if p.CutFrom != "" {
			line += ", cut from " + p.CutFrom
		}
		if podErr != nil {
			line += ": " + podErr.Error()
		}
		fmt.Fprintln(log, line)
		pods = append(pods, p)
	}
	if unreachable == len(pods) {
		return exitcode.Exit(exitcode.ExitPreflight, "the FODC proxy cannot be reached")
	}
	if !slices.ContainsFunc(pods, func(p podResult) bool { return p.Status != statusFailed }) {
		return exitcode.Exit(exitcode.ExitRuntime, "every pod failed, nothing was saved")
	}

	files, err := out.finish()
	if err != nil {
		return exitcode.Exit(exitcode.ExitRuntime, "%w", err)
	}
	if ctx.Err() != nil {
		return stopped(ctx)
	}
	coverage := coverageOf(pods)
	replaced, err := f.add(started, map[string]any{
		"version": 1,
		"tool":    m.Tool,
		"scope": map[string]any{
			"start": m.Start.UTC().Format(time.RFC3339), "end": m.End.UTC().Format(time.RFC3339), "pods": m.Pods,
		},
		"limits":         map[string]int64{"maxBytes": m.MaxBytes, "maxReplyBytes": maxReplyBytes},
		"resultCoverage": coverage,
		"history":        "unknown",
		"sampleTimes":    "unverified",
		"pods":           pods,
		"files":          files,
	})
	if replaced {
		out.keep()
	}
	if err != nil {
		return exitcode.Exit(exitcode.ExitRuntime, "%w", err)
	}
	fmt.Fprintf(log, "saved to %s; the files are private and not sanitized\n", m.Output)
	return exitcode.Exit(exitcode.ExitIncomplete, "the evidence may have gaps: coverage is %s", coverage)
}

func stopped(ctx context.Context) error {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return exitcode.Exit(exitcode.ExitRuntime, "--timeout reached, nothing was saved")
	}
	return exitcode.Exit(exitcode.ExitRuntime, "stopped, nothing was saved")
}

func coverageOf(pods []podResult) string {
	for _, p := range pods {
		if p.CutFrom != "" || p.Status != statusObserved && p.Status != statusNoSamples {
			return "partial"
		}
	}
	return "unknown"
}

// collectPod reads the window of one pod and writes its rows to out. The error says why the pod
// has not all its rows; a *writeError ends the run.
func collectPod(ctx context.Context, m Metrics, pod string, out *samplesFile) (podResult, error) {
	p := podResult{Pod: pod, RequestedAt: clock(time.Now())}
	r, err := fetch(ctx, m, pod)
	p.AnsweredAt = clock(time.Now())
	switch {
	case errors.Is(err, errReplyTooBig):
		p.Status, p.Reason = statusOverLimit, "reply_bytes"
		return p, err
	case errors.Is(err, errAmbiguous):
		p.Status = statusAmbiguous
		return p, err
	case err != nil:
		p.Status, p.Reason = statusFailed, failure(err)
		return p, err
	case len(r.samples) == 0:
		p.Status = statusNoSamples
		return p, nil
	}
	p.Observations = observe(r.samples)
	p.Rows, err = out.write(ctx, pod, r)
	if err != nil {
		return p, err
	}
	if p.Rows == 0 {
		p.Status, p.Reason = statusOverLimit, "csv_bytes"
		return p, nil
	}
	p.Status = statusObserved
	p.First, p.Last = second(r.samples[0].unixNano), second(r.samples[p.Rows-1].unixNano)
	if p.Rows < len(r.samples) {
		p.CutFrom = second(r.samples[p.Rows].unixNano)
	}
	return p, nil
}

const reasonUnreachable = "unreachable"

var errUnreachable = errors.New("no connection to the proxy")

// statusError is an answer other than 200.
type statusError int

func (e statusError) Error() string { return fmt.Sprintf("the proxy answered %d", int(e)) }

func fetch(ctx context.Context, m Metrics, pod string) (*reply, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	u := m.Proxy.JoinPath("metrics-windows")
	u.RawQuery = url.Values{
		"start_time": {m.Start.UTC().Format(time.RFC3339)},
		"end_time":   {m.End.UTC().Format(time.RFC3339)},
		"pod_name":   {pod},
	}.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	connected := false
	req = req.WithContext(httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(httptrace.GotConnInfo) { connected = true },
	}))
	// A request on a reused connection can be sent twice.
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DisableKeepAlives = true
	resp, err := (&http.Client{Transport: transport}).Do(req)
	if err != nil {
		// Without the URL, which may hold a credential.
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		if !connected {
			return nil, fmt.Errorf("%w: %w", errUnreachable, err)
		}
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, statusError(resp.StatusCode)
	}
	r, err := readReply(resp.Body, maxReplyBytes, pod, m.Start, m.End)
	if err != nil {
		return nil, fmt.Errorf("read the reply: %w", replyError{err})
	}
	return r, nil
}

// replyError is a failure after the proxy answered 200.
type replyError struct{ error }

func (e replyError) Unwrap() error { return e.error }

func failure(err error) string {
	var inReply replyError
	switch {
	case errors.Is(err, errUnreachable):
		return reasonUnreachable
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.As(err, &inReply):
		return "malformed_reply"
	}
	return "http_error"
}

// observe finds the median spacing of the sample times, which are sorted, and the spacings over
// 1.5 times that.
func observe(samples []sample) *observations {
	var intervals []int64
	for i := 1; i < len(samples); i++ {
		if d := samples[i].unixNano - samples[i-1].unixNano; d > 0 {
			intervals = append(intervals, d)
		}
	}
	if len(intervals) == 0 {
		return nil
	}
	slices.Sort(intervals)
	median := intervals[(len(intervals)-1)/2]
	o := &observations{MedianInterval: time.Duration(median).String(), Gaps: []gap{}}
	for i := 1; i < len(samples); i++ {
		if 2*(samples[i].unixNano-samples[i-1].unixNano) > 3*median {
			o.Gaps = append(o.Gaps, gap{Start: second(samples[i-1].unixNano), End: second(samples[i].unixNano)})
		}
	}
	return o
}

func second(unixNano int64) string { return time.Unix(0, unixNano).UTC().Format(time.RFC3339) }

func clock(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z") }

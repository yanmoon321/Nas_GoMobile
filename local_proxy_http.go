package nasapp

import (
	"bufio"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// handleProxyRequest forwards one local HTTP request over a libp2p stream.
func (n *MobileNode) handleProxyRequest(w http.ResponseWriter, r *http.Request) {
	requestStart := time.Now()
	n.mu.RLock()
	if n.h == nil {
		n.mu.RUnlock()
		http.Error(w, "node not started", http.StatusServiceUnavailable)
		return
	}
	h := n.h
	targetPeer := n.targetPeer
	n.mu.RUnlock()

	if targetPeer.ID == "" {
		n.logConnectionSnapshot("[Proxy] target peer 未设置")
		http.Error(w, "Target peer not set. Please connect to NAS first.", http.StatusServiceUnavailable)
		return
	}

	proto := r.Header.Get("stream-protocol")
	if proto == "" {
		proto = "/wxb_http"
	}
	r.Header.Del("stream-protocol")

	rid := time.Now().UnixNano()
	traceID := strings.TrimSpace(r.Header.Get("x-upload-trace-id"))
	fmt.Printf("Proxying request rid=%d trace=%s %s %s to protocol %s\n", rid, traceID, r.Method, r.URL.Path, proto)

	openStart := time.Now()
	stream, err := n.openStreamWithRecovery(h, targetPeer, proto, rid, r.ContentLength)
	if err != nil {
		n.logConnectionSnapshot(fmt.Sprintf("[Proxy] open stream 失败 rid=%d", rid))
		http.Error(w, fmt.Sprintf("failed to open stream: %v", err), http.StatusBadGateway)
		return
	}
	openDone := time.Now()
	defer func() { _ = stream.Close() }()

	stream.SetDeadline(time.Time{})

	writeStart := time.Now()
	if err := r.Write(stream); err != nil {
		fmt.Printf("Failed to write request rid=%d: %v\n", rid, err)
		http.Error(w, fmt.Sprintf("failed to write request: %v", err), http.StatusBadGateway)
		return
	}
	writeDone := time.Now()

	responseHeaderTimeout := proxyResponseHeaderTimeout(r.Method, r.URL.Path)
	stream.SetReadDeadline(time.Now().Add(responseHeaderTimeout))

	respStart := time.Now()
	resp, err := http.ReadResponse(bufio.NewReader(stream), r)
	if err != nil && shouldRecoverProxyResponseHeader(r.Method, r.URL.Path, r.ContentLength, err) {
		fmt.Printf("[Proxy] rid=%d 响应头前传输失败，安全请求执行一次受控恢复: %v\n", rid, err)
		failedConn := stream.Conn()
		_ = stream.Close()
		if retireFailedDirectConnForProxyFallback(h, targetPeer.ID, failedConn) {
			n.emitProxyRelayFallbackObservation(h, targetPeer.ID)
		}
		retryStream, retryResp, retryErr := n.retryProxyResponseHeader(
			h,
			targetPeer,
			proto,
			r,
			rid,
			responseHeaderTimeout,
		)
		if retryErr == nil {
			stream = retryStream
			resp = retryResp
			err = nil
			writeDone = time.Now()
			respStart = writeDone
			fmt.Printf("[Proxy] rid=%d 响应头恢复重试成功\n", rid)
		} else {
			err = fmt.Errorf("response header recovery failed after initial error %v: %w", err, retryErr)
		}
	}
	if err != nil {
		fmt.Printf(
			"[Proxy] response header failed rid=%d method=%s path=%s wait_ms=%d budget_ms=%d err=%v\n",
			rid,
			r.Method,
			r.URL.Path,
			time.Since(respStart).Milliseconds(),
			responseHeaderTimeout.Milliseconds(),
			err,
		)
		http.Error(w, fmt.Sprintf("failed to read response: %v", err), http.StatusBadGateway)
		return
	}
	respHeaderDone := time.Now()
	defer resp.Body.Close()

	copyProxyResponseHeaders(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)

	buf := make([]byte, 128*1024)
	bodyCopyStart := time.Now()
	writtenBodyBytes, copyErr := io.CopyBuffer(w, resp.Body, buf)
	bodyCopyDone := time.Now()
	if copyErr != nil {
		fmt.Printf("响应体拷贝失败 rid=%d err=%v\n", rid, copyErr)
	}
	fmt.Printf(
		"[UploadTrace][Proxy] rid=%d trace=%s method=%s path=%s proto=%s req_bytes=%d resp_status=%d resp_bytes=%d open_ms=%d write_req_ms=%d wait_resp_hdr_ms=%d copy_resp_body_ms=%d roundtrip_ms=%d total_ms=%d\n",
		rid,
		traceID,
		r.Method,
		r.URL.Path,
		proto,
		r.ContentLength,
		resp.StatusCode,
		writtenBodyBytes,
		openDone.Sub(openStart).Milliseconds(),
		writeDone.Sub(writeStart).Milliseconds(),
		respHeaderDone.Sub(respStart).Milliseconds(),
		bodyCopyDone.Sub(bodyCopyStart).Milliseconds(),
		bodyCopyDone.Sub(writeStart).Milliseconds(),
		bodyCopyDone.Sub(requestStart).Milliseconds(),
	)
}

var proxyHopByHopResponseHeaders = map[string]struct{}{
	"connection":          {},
	"keep-alive":          {},
	"proxy-authenticate":  {},
	"proxy-authorization": {},
	"te":                  {},
	"trailer":             {},
	"transfer-encoding":   {},
	"upgrade":             {},
}

func copyProxyResponseHeaders(destination http.Header, source http.Header) {
	connectionTokens := make(map[string]struct{})
	for _, value := range source.Values("Connection") {
		for _, token := range strings.Split(value, ",") {
			if name := strings.ToLower(strings.TrimSpace(token)); name != "" {
				connectionTokens[name] = struct{}{}
			}
		}
	}
	for name, values := range source {
		lowerName := strings.ToLower(name)
		if _, isHopByHop := proxyHopByHopResponseHeaders[lowerName]; isHopByHop {
			continue
		}
		if _, isConnectionScoped := connectionTokens[lowerName]; isConnectionScoped {
			continue
		}
		for _, value := range values {
			destination.Add(name, value)
		}
	}
}

package nasapp

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"
)

// proxyPortFallbackAttempts is the maximum number of ports tried after a bind conflict.
const proxyPortFallbackAttempts = 5

// StartProxy starts the local HTTP proxy server.
// proxyPort is the preferred local port. Later ports are tried on bind conflict.
// The returned value is the actual bound port.
func (n *MobileNode) StartProxy(proxyPort int) (actualPort int, err error) {
	defer func() {
		if r := recover(); r != nil {
			logRecoveredPanic("StartProxy", r)
			actualPort = 0
			err = fmt.Errorf("StartProxy panic: %v", r)
		}
	}()
	// Proxy ownership is part of the real host lifecycle. Serializing here
	// prevents a concurrent StartProxy from recreating a listener after Stop has
	// already completed its one proxy shutdown pass.
	n.lifecycleMu.Lock()
	defer n.lifecycleMu.Unlock()

	n.mu.RLock()
	hostRunning := n.h != nil && n.hostInstanceID != ""
	n.mu.RUnlock()
	if !hostRunning {
		return 0, fmt.Errorf("proxy requires a running host")
	}

	n.proxyMu.Lock()
	defer n.proxyMu.Unlock()

	n.mu.RLock()
	existingProxyPort := n.proxyActualPort
	proxyRunning := n.proxySrv != nil
	n.mu.RUnlock()
	if proxyRunning {
		fmt.Println("Proxy already started")
		return existingProxyPort, nil
	}

	var listener net.Listener
	boundPort := 0
	for i := 0; i < proxyPortFallbackAttempts; i++ {
		candidatePort := proxyPort + i
		addr := fmt.Sprintf("127.0.0.1:%d", candidatePort)
		listener, err = net.Listen("tcp", addr)
		if err == nil {
			tcpAddr, ok := listener.Addr().(*net.TCPAddr)
			if !ok || tcpAddr.Port <= 0 {
				_ = listener.Close()
				return 0, fmt.Errorf("proxy listener did not expose a TCP port")
			}
			boundPort = tcpAddr.Port
			if i > 0 {
				fmt.Printf("[Proxy] 首选端口 %d 被占用，使用备选端口: %d\n", proxyPort, boundPort)
			}
			break
		}
		if strings.Contains(err.Error(), "address already in use") {
			fmt.Printf("[Proxy] 端口 %d 被占用，尝试下一个...\n", candidatePort)
			continue
		}
		return 0, fmt.Errorf("proxy 端口绑定失败: %w", err)
	}
	if listener == nil {
		return 0, fmt.Errorf("proxy 端口绑定失败: 端口 %d-%d 均被占用", proxyPort, proxyPort+proxyPortFallbackAttempts-1)
	}

	server := &http.Server{
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 120 * time.Second,
		IdleTimeout:  90 * time.Second,
		ConnState: func(c net.Conn, st http.ConnState) {
			switch st {
			case http.StateNew:
				fmt.Printf("[Proxy] 新请求连接: %s\n", c.RemoteAddr())
			case http.StateClosed:
				fmt.Printf("[Proxy] 请求连接关闭: %s\n", c.RemoteAddr())
			}
		},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n.handleProxyRequest(w, r)
		}),
	}
	n.mu.Lock()
	// proxyMu makes this a defensive check for future callers that may publish
	// a proxy without using StartProxy.
	if n.proxySrv != nil {
		existingPort := n.proxyActualPort
		n.mu.Unlock()
		_ = listener.Close()
		return existingPort, nil
	}
	n.proxyActualPort = boundPort
	n.proxySrv = server
	n.mu.Unlock()

	fmt.Printf("[Proxy] 启动成功，监听端口: %d\n", boundPort)

	go func() {
		if err := server.Serve(listener); err != nil && err != http.ErrServerClosed {
			fmt.Printf("Proxy server failed: %v\n", err)
		}
	}()
	return boundPort, nil
}

// StopProxy stops only the local HTTP proxy, leaving the host and session alive.
func (n *MobileNode) StopProxy() (err error) {
	defer func() {
		if r := recover(); r != nil {
			logRecoveredPanic("StopProxy", r)
			err = fmt.Errorf("StopProxy panic: %v", r)
		}
	}()
	n.proxyMu.Lock()
	defer n.proxyMu.Unlock()

	n.mu.RLock()
	server := n.proxySrv
	n.mu.RUnlock()
	if server == nil {
		return nil
	}
	return n.stopProxyServer(server, server.Shutdown)
}

func (n *MobileNode) stopProxyServer(
	server *http.Server,
	shutdown func(context.Context) error,
) error {
	fmt.Println("关闭 HTTP 代理服务器...")
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	if err := shutdown(shutdownCtx); err != nil {
		// Shutdown already closes listeners. Keep the same server published so a
		// later Stop can continue waiting for accepted handlers; Server.Close
		// would terminate streams without waiting for their Registry permits.
		return fmt.Errorf("proxy handlers did not drain: %w", err)
	}
	n.mu.Lock()
	if n.proxySrv == server {
		n.proxySrv = nil
		n.proxyActualPort = 0
	}
	n.mu.Unlock()
	fmt.Println("HTTP 代理已停止")
	return nil
}

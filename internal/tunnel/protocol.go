package tunnel

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
)

const (
	// DefaultControlPort is bound strictly on 127.0.0.1 inside the klados-tunnel pod
	// and reached exclusively through Kubernetes API pods/portforward.
	DefaultControlPort = 49152

	// DefaultProbePort serves /healthz and /readyz on the pod IP for kubelet probes.
	DefaultProbePort = 49153

	// ProtocolVersion is negotiated during the initial tunnel handshake.
	ProtocolVersion = 1

	// MaxControlFrameBytes bounds control/handshake JSON messages.
	MaxControlFrameBytes = 2 << 20 // 2 MiB

	// MaxSyncFrameBytes bounds a single file-sync batch frame.
	MaxSyncFrameBytes = 32 << 20 // 32 MiB
)

// Stream type discriminator bytes written as the first byte of every yamux stream.
const (
	StreamTypeControl    byte = 0x01
	StreamTypeIngressTCP byte = 0x02
	StreamTypeEgressDial byte = 0x03
	StreamTypeSyncApply  byte = 0x04
)

// Control RPC operation names.
const (
	ControlOpGetEnv   = "get_env"
	ControlOpReadFile = "read_file"
	ControlOpPing     = "ping"
)

// Sync operation types.
const (
	SyncOpUpsert = "upsert"
	SyncOpDelete = "delete"
	SyncOpMkdir  = "mkdir"
)

// HandshakeRequest is sent by klados dev immediately upon connecting to the tunnel control port.
type HandshakeRequest struct {
	Version  int    `json:"version"`
	Token    string `json:"token"`
	ClientID string `json:"clientId,omitempty"`
}

// HandshakeResponse is returned by klados-tunnel before upgrading the connection to yamux.
type HandshakeResponse struct {
	OK      bool    `json:"ok"`
	Error   string  `json:"error,omitempty"`
	Mode    string  `json:"mode,omitempty"`
	Service string  `json:"service,omitempty"`
	Ports   []int32 `json:"ports,omitempty"`
}

// ControlRequest is sent on a StreamTypeControl yamux stream.
type ControlRequest struct {
	Op   string `json:"op"`
	Path string `json:"path,omitempty"`
}

// ControlResponse is returned on a StreamTypeControl yamux stream.
type ControlResponse struct {
	OK         bool              `json:"ok"`
	Error      string            `json:"error,omitempty"`
	Env        map[string]string `json:"env,omitempty"`
	MountFiles []string          `json:"mountFiles,omitempty"`
	FileData   []byte            `json:"fileData,omitempty"`
	FileMode   uint32            `json:"fileMode,omitempty"`
}

// IngressHeader opens a pod -> laptop reverse TCP stream for a cluster connection arriving on TargetPort.
type IngressHeader struct {
	TargetPort int32 `json:"targetPort"`
}

// EgressHeader opens a laptop -> pod forward TCP stream dialed from inside the pod's network namespace.
type EgressHeader struct {
	Network string `json:"network"`
	Address string `json:"address"`
}

// EgressResponse acknowledges whether the in-cluster dial succeeded.
type EgressResponse struct {
	OK    bool   `json:"ok"`
	Error string `json:"error,omitempty"`
}

// SyncOp represents one file mutation in a sync batch.
type SyncOp struct {
	Op   string `json:"op"`
	Path string `json:"path"`
	Mode uint32 `json:"mode,omitempty"`
	Data []byte `json:"data,omitempty"`
}

// SyncBatch is sent on a StreamTypeSyncApply yamux stream.
type SyncBatch struct {
	Ops []SyncOp `json:"ops"`
}

// SyncResult acknowledges application of a SyncBatch.
type SyncResult struct {
	OK      bool   `json:"ok"`
	Applied int    `json:"applied"`
	Error   string `json:"error,omitempty"`
}

func writeJSONFrame(w io.Writer, v any, maxBytes uint32) error {
	payload, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if uint32(len(payload)) > maxBytes {
		return fmt.Errorf("frame size %d exceeds maximum %d", len(payload), maxBytes)
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(payload)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err = w.Write(payload)
	return err
}

func readJSONFrame(r io.Reader, out any, maxBytes uint32) error {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n > maxBytes {
		return fmt.Errorf("frame size %d exceeds maximum %d", n, maxBytes)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return err
	}
	return json.Unmarshal(buf, out)
}

// pipeConns copies data bidirectionally between a and b, propagating TCP half-close when supported.
func pipeConns(a, b net.Conn) {
	var wg sync.WaitGroup
	wg.Add(2)
	copyHalf := func(dst, src net.Conn) {
		defer wg.Done()
		_, _ = io.Copy(dst, src)
		if cw, ok := dst.(interface{ CloseWrite() error }); ok {
			_ = cw.CloseWrite()
		}
	}
	go copyHalf(a, b)
	go copyHalf(b, a)
	wg.Wait()
	_ = a.Close()
	_ = b.Close()
}

// isEnvRedacted returns true when an environment variable should never be exported to developer laptops.
func isEnvRedacted(key string, patterns []string) bool {
	if strings.HasPrefix(key, "KLADOS_TUNNEL_") {
		return true
	}
	for _, pat := range patterns {
		pat = strings.TrimSpace(pat)
		if pat == "" {
			continue
		}
		if matched, err := path.Match(pat, key); err == nil && matched {
			return true
		}
		if matched, err := path.Match(strings.ToUpper(pat), strings.ToUpper(key)); err == nil && matched {
			return true
		}
	}
	return false
}

// blockedSystemMountPrefixes are never exported to laptops even if listed in container mounts.
var blockedSystemMountPrefixes = []string{
	"/var/run/secrets/kubernetes.io",
	"/proc",
	"/sys",
	"/dev",
}

func isBlockedSystemPath(cleanPath string) bool {
	for _, pfx := range blockedSystemMountPrefixes {
		if cleanPath == pfx || strings.HasPrefix(cleanPath, pfx+"/") {
			return true
		}
	}
	return false
}

// validateSafeMountPath verifies reqPath lies strictly within one of allowedRoots and is not a blocked system path.
func validateSafeMountPath(reqPath string, allowedRoots []string) (string, error) {
	if reqPath == "" {
		return "", errors.New("empty file path")
	}
	cleanReq := filepath.Clean(reqPath)
	if !filepath.IsAbs(cleanReq) {
		return "", fmt.Errorf("file path %q must be absolute", reqPath)
	}
	if isBlockedSystemPath(cleanReq) {
		return "", fmt.Errorf("access to system path %q is denied", cleanReq)
	}
	for _, root := range allowedRoots {
		cleanRoot := filepath.Clean(strings.TrimSpace(root))
		if cleanRoot == "" || !filepath.IsAbs(cleanRoot) || isBlockedSystemPath(cleanRoot) {
			continue
		}
		if cleanReq == cleanRoot || strings.HasPrefix(cleanReq, cleanRoot+string(filepath.Separator)) {
			// Resolve symlinks on the target and root to prevent symlink escape outside allowedRoot.
			evalRoot, err := filepath.EvalSymlinks(cleanRoot)
			if err != nil {
				evalRoot = cleanRoot
			}
			evalReq, err := filepath.EvalSymlinks(cleanReq)
			if err != nil {
				return "", fmt.Errorf("resolve file %q: %w", cleanReq, err)
			}
			if isBlockedSystemPath(evalReq) {
				return "", fmt.Errorf("resolved path %q is a blocked system path", evalReq)
			}
			if evalReq == evalRoot || strings.HasPrefix(evalReq, evalRoot+string(filepath.Separator)) {
				return evalReq, nil
			}
			// Kubernetes ConfigMap/Secret volumes mount symlinks pointing to ..data/<file> inside the same mount dir;
			// evalReq will still be inside evalRoot. Reject anything escaping evalRoot.
			return "", fmt.Errorf("file %q resolves outside mount root %q", reqPath, cleanRoot)
		}
	}
	return "", fmt.Errorf("file %q is not within any allowed mount path", reqPath)
}

// validateSafeSyncPath confines a relative sync path strictly inside baseDir.
func validateSafeSyncPath(baseDir, relPath string) (string, error) {
	if baseDir == "" {
		return "", errors.New("sync directory is not configured")
	}
	if relPath == "" {
		return "", errors.New("empty sync path")
	}
	if strings.HasPrefix(relPath, "/") || strings.HasPrefix(relPath, "\\") {
		return "", fmt.Errorf("sync path %q must be relative", relPath)
	}
	cleanRel := filepath.Clean(filepath.FromSlash(relPath))
	if cleanRel == "." || cleanRel == ".." || strings.HasPrefix(cleanRel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("sync path %q escapes workspace", relPath)
	}
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		return "", err
	}
	evalBase, err := filepath.EvalSymlinks(absBase)
	if err != nil {
		if !os.IsNotExist(err) {
			return "", err
		}
		evalBase = absBase
	}
	target := filepath.Join(evalBase, cleanRel)
	if target != evalBase && !strings.HasPrefix(target, evalBase+string(filepath.Separator)) {
		return "", fmt.Errorf("sync path %q escapes workspace %q", relPath, evalBase)
	}
	// Walk existing ancestor directories to make sure no intermediate symlink points outside evalBase.
	parent := filepath.Dir(target)
	for cur := parent; cur != evalBase && cur != string(filepath.Separator) && cur != "."; cur = filepath.Dir(cur) {
		if info, statErr := os.Lstat(cur); statErr == nil {
			if info.Mode()&os.ModeSymlink != 0 {
				return "", fmt.Errorf("sync path %q traverses symlink %q", relPath, cur)
			}
		}
	}
	if info, statErr := os.Lstat(target); statErr == nil && info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("sync target %q is a symlink", relPath)
	}
	return target, nil
}

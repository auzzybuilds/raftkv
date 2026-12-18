// Command raftctl is a small CLI client for raftkv nodes.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

const usage = `Usage: raftctl [--addr URL] <command> [args]

Commands:
  get <key>                     Read a key
  put <key> <value>             Set a key
  delete <key>                  Delete a key
  cas <key> --old <v> --new <v> Compare-and-swap (omit --old to require the key is absent)
  status                        Show Raft status
  health                        Check /healthz

Default address: http://127.0.0.1:8081 (the client follows leader redirects)
`

func main() {
	addr, args := extractAddr(os.Args[1:])
	if addr == "" {
		addr = "http://127.0.0.1:8081"
	}
	addr = strings.TrimRight(addr, "/")
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		fmt.Print(usage)
		return
	}
	client := &http.Client{Timeout: 15 * time.Second}
	cmd, rest := args[0], args[1:]
	var err error
	switch cmd {
	case "get":
		err = cmdGet(client, addr, rest)
	case "put":
		err = cmdPut(client, addr, rest)
	case "delete":
		err = cmdDelete(client, addr, rest)
	case "cas":
		err = cmdCAS(client, addr, rest)
	case "status":
		err = cmdRaw(client, addr, http.MethodGet, "/status", nil)
	case "health":
		err = cmdRaw(client, addr, http.MethodGet, "/healthz", nil)
	default:
		err = fmt.Errorf("unknown command %q", cmd)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "raftctl:", err)
		os.Exit(1)
	}
}

func extractAddr(args []string) (string, []string) {
	addr := ""
	out := make([]string, 0, len(args))
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "--addr" && i+1 < len(args):
			addr = args[i+1]
			i++
		case strings.HasPrefix(a, "--addr="):
			addr = strings.TrimPrefix(a, "--addr=")
		default:
			out = append(out, a)
		}
	}
	return addr, out
}

func do(client *http.Client, method, url string, body io.Reader, contentType string) (*http.Response, []byte, error) {
	req, err := http.NewRequest(method, url, body)
	if err != nil {
		return nil, nil, err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp, nil, err
	}
	if resp.StatusCode >= 400 {
		return resp, raw, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return resp, raw, nil
}

func cmdGet(client *http.Client, addr string, args []string) error {
	if len(args) != 1 {
		return fmt.Errorf("usage: raftctl get <key>")
	}
	_, raw, err := do(client, http.MethodGet, addr+"/kv/"+args[0], nil, "")
	if err != nil {
		return err
	}
	fmt.Println(string(raw))
	return nil
}

func cmdPut(client *http.Client, addr string, args []string) error {
	if len(args) != 2 {
		return fmt.Errorf("usage: raftctl put <key> <value>")
	}
	_, raw, err := do(client, http.MethodPut, addr+"/kv/"+args[0], strings.NewReader(args[1]), "text/plain")
	if err != nil {
		return err
	}
	fmt.Println(strings.TrimSpace(string(raw)))
	return nil
}

func cmdDelete(client *http.Client, addr string, args []string) error {
	if len(args) != 1 {
		return fmt.Errorf("usage: raftctl delete <key>")
	}
	_, raw, err := do(client, http.MethodDelete, addr+"/kv/"+args[0], nil, "")
	if err != nil {
		return err
	}
	fmt.Println(strings.TrimSpace(string(raw)))
	return nil
}

func cmdCAS(client *http.Client, addr string, args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("usage: raftctl cas <key> [--old <value>] --new <value>")
	}
	key := args[0]
	var oldValue *string
	newValue := ""
	haveNew := false
	for i := 1; i < len(args); i++ {
		switch args[i] {
		case "--old":
			if i+1 >= len(args) {
				return fmt.Errorf("--old needs a value")
			}
			v := args[i+1]
			oldValue = &v
			i++
		case "--new":
			if i+1 >= len(args) {
				return fmt.Errorf("--new needs a value")
			}
			newValue = args[i+1]
			haveNew = true
			i++
		default:
			return fmt.Errorf("unexpected argument %q", args[i])
		}
	}
	if !haveNew {
		return fmt.Errorf("--new is required")
	}
	payload, _ := json.Marshal(map[string]any{"old": oldValue, "new": newValue})
	_, raw, err := do(client, http.MethodPost, addr+"/kv/"+key+"/cas", bytes.NewReader(payload), "application/json")
	if err != nil {
		return err
	}
	fmt.Println(strings.TrimSpace(string(raw)))
	return nil
}

func cmdRaw(client *http.Client, addr, method, path string, body io.Reader) error {
	_, raw, err := do(client, method, addr+path, body, "")
	if err != nil {
		return err
	}
	var v any
	if json.Unmarshal(raw, &v) == nil {
		pretty, _ := json.MarshalIndent(v, "", "  ")
		fmt.Println(string(pretty))
	} else {
		fmt.Println(strings.TrimSpace(string(raw)))
	}
	return nil
}

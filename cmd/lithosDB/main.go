package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"

	lsm "github.com/mayank01374/lithosdb/internal/db"
)

func main() {
	dir := flag.String("dir", "./data", "database directory")
	flag.Parse()
	db, err := lsm.Open(lsm.DefaultOptions(*dir))
	must(err)
	defer db.Close()

	fmt.Println("lithosDB shell: put <k> <v> | get <k> | del <k> | scan | stats | compact | exit")
	sc := bufio.NewScanner(os.Stdin)
	for {
		fmt.Print("> ")
		if !sc.Scan() {
			break
		}
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, " ", 3)
		switch parts[0] {
		case "put":
			if len(parts) != 3 {
				fmt.Println("usage: put <key> <value>")
				continue
			}
			fmt.Println(ok(db.Put([]byte(parts[1]), []byte(parts[2]))))
		case "get":
			if len(parts) < 2 {
				fmt.Println("usage: get <key>")
				continue
			}
			v, err := db.Get([]byte(parts[1]))
			if errors.Is(err, lsm.ErrNotFound) {
				fmt.Println("not found")
			} else if err != nil {
				fmt.Println("error:", err)
			} else {
				fmt.Println(string(v))
			}
		case "del":
			if len(parts) < 2 {
				fmt.Println("usage: del <key>")
				continue
			}
			fmt.Println(ok(db.Delete([]byte(parts[1]))))
		case "scan":
			it, err := db.NewIterator()
			if err != nil {
				fmt.Println("error:", err)
				continue
			}
			for it.Next() {
				fmt.Printf("%s=%s\n", it.Key(), it.Value())
			}
			_ = it.Close()
		case "stats":
			b, _ := json.MarshalIndent(db.Stats(), "", "  ")
			fmt.Println(string(b))
		case "compact":
			compacted, err := db.Compact()
			if err != nil {
				fmt.Println("error:", err)
			} else if compacted {
				fmt.Println("ok")
			} else {
				fmt.Println("nothing to compact")
			}
		case "exit", "quit":
			return
		default:
			fmt.Println("unknown command")
		}
	}
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}
func ok(err error) string {
	if err != nil {
		return "error: " + err.Error()
	}
	return "ok"
}

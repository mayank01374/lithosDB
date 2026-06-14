package main

import (
	"fmt"
	"log"

	lsm "github.com/mayank01374/lithosdb"
)

func main() {
	opt := lsm.DefaultOptions("./example-data")
	opt.MemTableBytes = 1 << 20
	db, err := lsm.Open(opt)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	_ = db.Put([]byte("user:1"), []byte("Mayank"))
	_ = db.Put([]byte("user:2"), []byte("IITG"))

	v, err := db.Get([]byte("user:1"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(v))
}

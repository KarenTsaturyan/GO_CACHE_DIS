package main

import (
	dc "dis-cache"
	"flag"
	"fmt"
	"net/http"
	"strings"
	"time"
)

var port string
var peers string

func main() {
	flag.StringVar(&port, "port", ":8080", "HTTP server port")
	flag.StringVar(&peers, "peers", "", "Comma-separated list of peer addresses")

	flag.Parse()

	peerList := strings.Split(peers, ",")

	cs := dc.NewCacheServer(peerList)
	cs.Cache.StartEvictionTicker(1 * time.Minute)
	http.HandleFunc("/set", cs.SetHandler)
	http.HandleFunc("/get", cs.GetHandler)
	err := http.ListenAndServe(port, nil)
	if err != nil {
		fmt.Println(err)
		return
	}
}

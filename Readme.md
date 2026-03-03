```
//First replica
go run cmd/main.go -port=:8080 -peers=http://localhost:8081


// Second
go run cmd/main.go -port=:8081 -peers=http://localhost:8080

```

So we can post 
```
curl -X POST -d '{"key":"foo","value":"bar"}' -H "Content-Type:
application/json" http://localhost:8080/set
```

one replcica, and get from another

curl http://localhost:8081/get?key=foo
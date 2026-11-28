package main

import (
	"log"

	"github.com/megachat/megachat/internal/chat/repository"
	"github.com/megachat/megachat/internal/common/config"
)

func main() {
	c := config.Load()
	if err := repository.Migrate(c.ScyllaDB.Hosts, c.ScyllaDB.Keyspace); err != nil {
		log.Fatal(err)
	}
}

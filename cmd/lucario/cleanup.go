package main

import (
	"bufio"
	"fmt"
	"os"
	"strings"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/config"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/redis"
)

func runCleanup(_ []string) error {
	fmt.Print("This will delete ALL keys in Redis. Continue? [y/N] ")
	line, err := bufio.NewReader(os.Stdin).ReadString('\n')
	if err != nil {
		return fmt.Errorf("read input: %w", err)
	}
	if s := strings.TrimSpace(strings.ToLower(line)); s != "y" && s != "yes" {
		return fmt.Errorf("aborted")
	}

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load configuration: %w", err)
	}

	client, err := redis.New(cfg.RedisResource)
	if err != nil {
		return fmt.Errorf("create redis client: %w", err)
	}
	defer client.Close()

	if err := client.GetClient().FlushDB().Err(); err != nil {
		return fmt.Errorf("flushdb: %w", err)
	}
	fmt.Println("all keys deleted")
	return nil
}

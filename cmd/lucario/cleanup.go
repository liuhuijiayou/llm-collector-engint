package main

import (
	"bufio"
	"fmt"
	"os"
	"strings"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/config"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/leader"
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

	rc := client.GetClient()
	var cursor uint64
	var deleted int
	for {
		var keys []string
		keys, cursor, err = rc.Scan(cursor, "*", 100).Result()
		if err != nil {
			return fmt.Errorf("scan: %w", err)
		}
		var toDelete []string
		for _, k := range keys {
			if k != leader.RedisKey {
				toDelete = append(toDelete, k)
			}
		}
		if len(toDelete) > 0 {
			n, e := rc.Del(toDelete...).Result()
			if e != nil {
				return fmt.Errorf("del: %w", e)
			}
			deleted += int(n)
		}
		if cursor == 0 {
			break
		}
	}
	fmt.Printf("deleted %d keys (skipped %s)\n", deleted, leader.RedisKey)
	return nil
}

// Package redis owns the shared Redis connection.
package redis

import (
	goredis "github.com/go-redis/redis/v7"

	"git.corp.kuaishou.com/infra/infra-framework-go.git/kedis"
)

type Client struct{ client *kedis.Kedis }

func New(resource string) (*Client, error) {
	client, err := kedis.NewKedis(resource)
	if err != nil {
		return nil, err
	}
	return &Client{client: client}, nil
}

func (c *Client) Commands() *kedis.Kedis { return c.client }

// GetClient returns a per-call direct Redis connection. Per kedis docs, the
// result must not be cached; call once per operation. Use for commands
// unsupported by the twemproxy layer (EVAL, MULTI/EXEC).
func (c *Client) GetClient() goredis.Cmdable { return c.client.GetClient() }

func (c *Client) Close() error { return c.client.Close() }

// Package redis owns the shared Redis connection.
package redis

import (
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

func (c *Client) Close() error { return c.client.Close() }

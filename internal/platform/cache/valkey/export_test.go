package valkeyview

import goredis "github.com/redis/go-redis/v9"

func (c *Client) Raw() *goredis.Client { return c.raw }

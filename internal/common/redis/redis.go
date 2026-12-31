package redis

import (
	"context"
	"os"
	"strconv"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

type Client struct{ rdb *goredis.Client }

func NewFromEnv() *Client {
	addr := strings.TrimSpace(os.Getenv("REDIS_ADDR"))
	if addr == "" {
		return nil
	}
	db := 0
	if raw := strings.TrimSpace(os.Getenv("REDIS_DB")); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil {
			db = parsed
		}
	}
	return &Client{rdb: goredis.NewClient(&goredis.Options{
		Addr:     addr,
		Password: os.Getenv("REDIS_PASSWORD"),
		DB:       db,
	})}
}

// incrWithin увеличивает счётчик и задаёт ему срок одной операцией. Двумя
// запросами нельзя: не прошёл второй — счётчик живёт вечно, и тот, кого он
// ограничивает, остаётся заблокированным навсегда. Срок возвращается и ключам,
// у которых он так потерялся.
var incrWithin = goredis.NewScript(`
local n = redis.call('INCR', KEYS[1])
if n == 1 or redis.call('PTTL', KEYS[1]) < 0 then
	redis.call('PEXPIRE', KEYS[1], ARGV[1])
end
return n
`)

// IncrWithin считает обращения за окно ttl, которое начинается с первого.
func (c *Client) IncrWithin(ctx context.Context, key string, ttl time.Duration) (int64, error) {
	return incrWithin.Run(ctx, c.rdb, []string{key}, ttl.Milliseconds()).Int64()
}

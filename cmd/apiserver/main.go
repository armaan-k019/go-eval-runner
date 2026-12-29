// Command apiserver serves the REST API and WebSocket run streams. It is
// stateless, so several replicas can run behind a load balancer; with -redis
// set they share one stats cache.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	pb "github.com/armaan-k019/go-eval-runner/gen/evalrunnerv1"
	"github.com/armaan-k019/go-eval-runner/internal/api"
	"github.com/armaan-k019/go-eval-runner/internal/metrics"
	"github.com/armaan-k019/go-eval-runner/internal/rpc"
	"github.com/armaan-k019/go-eval-runner/internal/store"
)

func main() {
	addr := flag.String("addr", envOr("EVALRUNNER_HTTP_ADDR", ":8080"), "HTTP listen address")
	metricsAddr := flag.String("metrics-addr", envOr("EVALRUNNER_METRICS_ADDR", ":9092"), "Prometheus /metrics address")
	dsn := flag.String("dsn", envOr("EVALRUNNER_DSN", "postgres://eval:eval@localhost:5432/eval?sslmode=disable"), "Postgres DSN")
	coordAddr := flag.String("coordinator", envOr("EVALRUNNER_COORDINATOR", "localhost:7070"), "coordinator gRPC address")
	redisAddr := flag.String("redis", envOr("EVALRUNNER_REDIS", ""), "Redis address for the shared stats cache (empty disables it)")
	ttl := flag.Duration("stats-ttl", 250*time.Millisecond, "cache lifetime of a live run's stats")
	push := flag.Duration("push", 500*time.Millisecond, "WebSocket push interval")
	origins := flag.String("origins", envOr("EVALRUNNER_ORIGINS", "localhost:3000"), "comma-separated browser origins allowed for CORS and WebSockets")
	dbConns := flag.Int("db-conns", 16, "Postgres pool size")
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	st, err := store.OpenWait(ctx, *dsn, int32(*dbConns), log)
	if err != nil {
		log.Error("open store", "err", err)
		os.Exit(1)
	}
	defer st.Close()

	conn, err := rpc.Dial(*coordAddr)
	if err != nil {
		log.Error("dial coordinator", "err", err)
		os.Exit(1)
	}
	defer conn.Close()

	var cache *api.RedisStats
	if *redisAddr != "" {
		rdb := redis.NewClient(&redis.Options{Addr: *redisAddr})
		defer rdb.Close()
		cache = &api.RedisStats{RDB: rdb, TTL: *ttl, DoneTTL: time.Hour}
	}

	reg := metrics.NewRegistry()
	m := api.NewMetrics(reg)
	msrv := metrics.Serve(*metricsAddr, reg)
	defer msrv.Close()

	s := api.New(st, cache, pb.NewCoordinatorClient(conn), api.Config{
		PushInterval: *push,
		AllowOrigins: strings.Split(*origins, ","),
	}, m, log)
	srv := &http.Server{Addr: *addr, Handler: s.Handler(), ReadHeaderTimeout: 10 * time.Second}
	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Error("listen", "err", err)
		os.Exit(1)
	}
	log.Info("apiserver listening", "addr", *addr, "redis", *redisAddr != "", "coordinator", *coordAddr)
	if err := serve(ctx, srv, lis); err != nil {
		log.Error("serve", "err", err)
		os.Exit(1)
	}
}

// serve runs srv until ctx is cancelled, then waits up to 5 s for requests in
// flight. Serve returns as soon as Shutdown starts, so returning on that alone
// would cut those requests off.
func serve(ctx context.Context, srv *http.Server, lis net.Listener) error {
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(sctx)
	}()
	if err := srv.Serve(lis); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	<-drained
	return nil
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

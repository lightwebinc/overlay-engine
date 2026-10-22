// Package store opens the engine's MongoDB storage (upstream
// pkg/storage/mongodb, unmodified) and times the two storage stages of an
// admission: payload publication, which runs outside the commit transaction,
// and the overlay-admission-v1 commit itself.
//
// Injecting this Store into the engine switches EVERY submit to the
// overlay-admission-v1 path (engine.GetAdmissionStorage finds the
// capability). That is a side effect of the type, not a flag; Open asserts it
// so the host can never run the legacy commit path by accident.
package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-overlay-services/pkg/storage/mongodb"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"github.com/lightwebinc/overlay-engine/internal/metrics"
)

// Store is the upstream store with the storage stages timed. Every other
// method is upstream's, promoted.
type Store struct {
	*mongodb.Store
	client *mongo.Client
}

// Compile-time: the engine must see both capabilities on the wrapper.
var (
	_ engine.Storage          = (*Store)(nil)
	_ engine.AdmissionStorage = (*Store)(nil)
)

// Config is what Open needs.
type Config struct {
	URI      string
	Database string
	Scope    engine.StorageScope
	// Lease is upstream's LeaseDuration; zero keeps its default.
	Lease time.Duration
}

// Open connects, checks that the server is a replica set (multi-document
// transactions need one), bootstraps upstream's schema and asserts the
// admission path.
func Open(ctx context.Context, cfg Config) (*Store, error) {
	client, err := mongo.Connect(options.Client().ApplyURI(cfg.URI).
		SetServerSelectionTimeout(10 * time.Second).SetConnectTimeout(10 * time.Second).SetMaxPoolSize(32))
	if err != nil {
		return nil, fmt.Errorf("store: connect: %w", err)
	}
	fail := func(err error) (*Store, error) {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return nil, errors.Join(err, client.Disconnect(cctx))
	}
	if err := client.Ping(ctx, readpref.Primary()); err != nil {
		return fail(fmt.Errorf("store: ping: %w", err))
	}
	var hello struct {
		SetName string `bson:"setName"`
	}
	if err := client.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
		return fail(fmt.Errorf("store: hello: %w", err))
	}
	if hello.SetName == "" {
		return fail(errors.New("store: MongoDB is not a replica set member; overlay-admission-v1 needs multi-document transactions (run mongod --replSet and rs.initiate())"))
	}
	inner, err := mongodb.New(ctx, client, mongodb.Config{Database: cfg.Database, Scope: cfg.Scope, LeaseDuration: cfg.Lease})
	if err != nil {
		return fail(fmt.Errorf("store: %w", err))
	}
	s := &Store{Store: inner, client: client}
	if engine.GetAdmissionStorage(s) == nil {
		return fail(errors.New("store: the storage does not advertise overlay-admission-v1; refusing the legacy commit path"))
	}
	return s, nil
}

// Close disconnects the client Open created.
func (s *Store) Close(ctx context.Context) error {
	return s.client.Disconnect(ctx)
}

// Ping is the readiness check.
func (s *Store) Ping(ctx context.Context) error {
	return s.client.Ping(ctx, readpref.Primary())
}

// AdmissionStorage returns the wrapper, so the engine commits through the
// timed CommitAdmission below.
func (s *Store) AdmissionStorage() engine.AdmissionStorage { return s }

// CommitAdmission times upstream's commit as StageCommit.
func (s *Store) CommitAdmission(ctx context.Context, plan engine.AdmissionCommit) (engine.AdmissionCommitResult, error) {
	start := time.Now()
	r, err := s.Store.CommitAdmission(ctx, plan)
	metrics.StagesFrom(ctx).Add(metrics.StageCommit, time.Since(start))
	return r, err
}

// PublishPayload times upstream's payload publication as StagePayload.
func (s *Store) PublishPayload(ctx context.Context, ref engine.AdmissionPayloadRef, reader io.Reader) error {
	start := time.Now()
	err := s.Store.PublishPayload(ctx, ref, reader)
	metrics.StagesFrom(ctx).Add(metrics.StagePayload, time.Since(start))
	return err
}

package handler

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/gocql/gocql"
)

var ErrMessageConflict = errors.New("client message ID already used for a different payload")

type MessageIdentity struct {
	ID          string
	Timestamp   int64
	Fingerprint string
	Accepted    bool
}

type IdentityStore interface {
	Reserve(context.Context, string, string, string, MessageIdentity) (MessageIdentity, error)
	Accept(context.Context, string, string, string, MessageIdentity) error
}

type ScyllaIdentityStore struct{ DB *gocql.Session }

func (s ScyllaIdentityStore) Reserve(ctx context.Context, uid, room, client string, candidate MessageIdentity) (MessageIdentity, error) {
	if s.DB == nil {
		return MessageIdentity{}, errors.New("database unavailable")
	}

	applied, err := s.DB.Query(`INSERT INTO message_identity (sender_id,room_id,client_id,msg_id,timestamp_ms,fingerprint,accepted) VALUES (?,?,?,?,?,?,false) IF NOT EXISTS`, uid, room, client, candidate.ID, candidate.Timestamp, candidate.Fingerprint).WithContext(ctx).MapScanCAS(map[string]interface{}{})
	if err != nil {
		return MessageIdentity{}, err
	}

	if applied {
		return candidate, nil
	}

	var old MessageIdentity
	err = s.DB.Query(`SELECT msg_id,timestamp_ms,fingerprint,accepted FROM message_identity WHERE sender_id=? AND room_id=? AND client_id=?`, uid, room, client).WithContext(ctx).Scan(&old.ID, &old.Timestamp, &old.Fingerprint, &old.Accepted)
	if err != nil {
		return old, err
	}

	if old.Fingerprint != candidate.Fingerprint {
		return old, ErrMessageConflict
	}

	return old, nil
}

func (s ScyllaIdentityStore) Accept(ctx context.Context, uid, room, client string, identity MessageIdentity) error {
	ttl := int(time.Until(time.UnixMilli(identity.Timestamp).Add(7 * 24 * time.Hour)).Seconds())
	if ttl < 1 {
		return errors.New("retry identity expired")
	}

	applied, err := s.DB.Query(`UPDATE message_identity USING TTL ? SET accepted=true WHERE sender_id=? AND room_id=? AND client_id=? IF msg_id=?`, ttl, uid, room, client, identity.ID).WithContext(ctx).MapScanCAS(map[string]interface{}{})
	if err != nil {
		return err
	}

	if !applied {
		return errors.New("retry identity expired")
	}

	return nil
}

func fingerprint(p SendMessagePayload) string {
	p.MsgID = ""
	b, _ := json.Marshal(p)
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

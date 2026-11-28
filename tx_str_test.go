package flashdb

import (
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestFlashDB_GetSet(t *testing.T) {
	db := getTestDB()
	defer db.Close()
	defer os.RemoveAll(tmpDir)

	if err := db.Update(func(tx *Tx) error {
		err := tx.Set("foo", "bar")
		assert.Equal(t, nil, err)
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.View(func(tx *Tx) error {
		val, err := tx.Get("foo")
		assert.Equal(t, nil, err)
		assert.Equal(t, "bar", val)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestFlashDB_SetEx(t *testing.T) {
	db := getTestDB()
	defer db.Close()
	defer os.RemoveAll(tmpDir)

	if err := db.Update(func(tx *Tx) error {
		err := tx.SetEx("foo", "1", -4)
		assert.NotEmpty(t, err)

		err = tx.SetEx("foo", "1", 993)
		assert.Empty(t, err)
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.View(func(tx *Tx) error {
		val, err := tx.Get("foo")
		assert.NoError(t, err)
		assert.Equal(t, "1", val)

		ttl := tx.TTL("foo")
		assert.True(t, ttl > 0 && ttl <= 993)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestFlashDB_SetExReload(t *testing.T) {
	db := getTestDB()
	defer os.RemoveAll(tmpDir)

	if err := db.Update(func(tx *Tx) error {
		return tx.SetEx("foo", "bar", 30)
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	reloaded := getTestDB()
	defer reloaded.Close()

	if err := reloaded.View(func(tx *Tx) error {
		val, err := tx.Get("foo")
		assert.NoError(t, err)
		assert.Equal(t, "bar", val)

		ttl := tx.TTL("foo")
		assert.True(t, ttl > 0 && ttl <= 30)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestFlashDB_ExpireKeepsValue(t *testing.T) {
	db := getTestDB()
	defer os.RemoveAll(tmpDir)

	if err := db.Update(func(tx *Tx) error {
		return tx.SetEx("foo", "bar", 30)
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		return tx.Expire("foo", 60)
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.View(func(tx *Tx) error {
		val, err := tx.Get("foo")
		assert.NoError(t, err)
		assert.Equal(t, "bar", val)

		ttl := tx.TTL("foo")
		assert.True(t, ttl > 0 && ttl <= 60)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	reloaded := getTestDB()
	defer reloaded.Close()

	if err := reloaded.View(func(tx *Tx) error {
		val, err := tx.Get("foo")
		assert.NoError(t, err)
		assert.Equal(t, "bar", val)

		ttl := tx.TTL("foo")
		assert.True(t, ttl > 0 && ttl <= 60)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestFlashDB_Delete(t *testing.T) {
	db := getTestDB()
	defer db.Close()
	defer os.RemoveAll(tmpDir)

	if err := db.Update(func(tx *Tx) error {
		err := tx.Set("foo", "bar")
		assert.Equal(t, err, nil)

		err = tx.Delete("foo")
		assert.Equal(t, err, nil)

		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.View(func(tx *Tx) error {
		val, err := tx.Get("foo")
		assert.Empty(t, val)
		assert.Equal(t, ErrInvalidKey, err)
		return nil
	}); err != nil {
		t.Fatal(err)
	}

}

func TestFlashDB_TTL(t *testing.T) {
	db := getTestDB()
	defer db.Close()
	defer os.RemoveAll(tmpDir)

	if err := db.Update(func(tx *Tx) error {
		err := tx.SetEx("foo", "bar", 20)
		assert.Equal(t, err, nil)

		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.View(func(tx *Tx) error {
		ttl := tx.TTL("foo")
		assert.Equal(t, int(ttl), 20)
		return nil
	}); err != nil {
		t.Fatal(err)
	}

}

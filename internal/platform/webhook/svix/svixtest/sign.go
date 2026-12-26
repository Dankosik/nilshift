package svixtest

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"net/http"
	"strconv"
	"time"
)

func Headers(secret []byte, id string, timestamp time.Time, body []byte) http.Header {
	seconds := strconv.FormatInt(timestamp.Unix(), 10)
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(id + "." + seconds + "."))
	mac.Write(body)
	h := make(http.Header)
	h.Set("Svix-Id", id)
	h.Set("Svix-Timestamp", seconds)
	h.Set("Svix-Signature", "v1,"+base64.StdEncoding.EncodeToString(mac.Sum(nil)))
	return h
}

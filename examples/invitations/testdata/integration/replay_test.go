//go:build integration

package integration_test

import "testing"

func TestCreateReplay(t *testing.T) {
	site := newSite(t)
	api := site.mount(t, appPool(t, site.config))
	site.observe(t).requireEmpty(t)

	id := requireCreated(t, site.create(t, api, email))
	accepted := site.observe(t)
	if accepted.requireCreate(t) != id {
		t.Fatal("response differs from the accepted invitation")
	}

	if requireCreated(t, site.create(t, api, email)) != id {
		t.Fatal("replay changed the invitation ID")
	}
	accepted.requireSame(t, site.observe(t))
}

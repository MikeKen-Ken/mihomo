package geodata

import "testing"

func TestClearGeoCaches(t *testing.T) {
	ClearGeoSiteRawListCache()
	ClearGeoSiteCache()
	ClearGeoIPCache()
	ClearAllGeoCache()
}

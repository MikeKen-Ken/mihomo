package memconservative

import (
	"bytes"
	"fmt"
	"runtime"
	"strings"

	"github.com/metacubex/mihomo/component/geodata"
	"github.com/metacubex/mihomo/component/geodata/router"
	"google.golang.org/protobuf/proto"
)

type memConservativeLoader struct {
	geoipcache   GeoIPCache
	geositecache GeoSiteCache
}

func (m *memConservativeLoader) LoadIPByPath(filename, country string) ([]*router.CIDR, error) {
	defer runtime.GC()
	geoip, err := m.geoipcache.Unmarshal(filename, country)
	if err != nil {
		return nil, fmt.Errorf("failed to decode geodata file: %s, base error: %s", filename, err.Error())
	}
	return geoip.Cidr, nil
}

func (m *memConservativeLoader) LoadIPByBytes(geoipBytes []byte, country string) ([]*router.CIDR, error) {
	entryBytes, err := emitBytes(bytes.NewReader(geoipBytes), country)
	switch err {
	case nil:
		var geoip router.GeoIP
		if err := proto.Unmarshal(entryBytes, &geoip); err != nil {
			return nil, err
		}
		return geoip.Cidr, nil
	case errCodeNotFound:
		return nil, fmt.Errorf("country code %s not found", country)
	case errFailedToReadBytes, errFailedToReadExpectedLenBytes,
		errInvalidGeodataFile, errInvalidGeodataVarintLength:
		var geoipList router.GeoIPList
		if err := proto.Unmarshal(geoipBytes, &geoipList); err != nil {
			return nil, err
		}
		for _, geoip := range geoipList.GetEntry() {
			if strings.EqualFold(country, geoip.GetCountryCode()) {
				return geoip.Cidr, nil
			}
		}
		return nil, fmt.Errorf("country code %s not found", country)
	default:
		return nil, err
	}
}

func (m *memConservativeLoader) LoadSiteByPath(filename, list string) ([]*router.Domain, error) {
	defer runtime.GC()
	geosite, err := m.geositecache.Unmarshal(filename, list)
	if err != nil {
		return nil, fmt.Errorf("failed to decode geodata file: %s, base error: %s", filename, err.Error())
	}
	return geosite.Domain, nil
}

func (m *memConservativeLoader) LoadSiteByBytes(geositeBytes []byte, list string) ([]*router.Domain, error) {
	entryBytes, err := emitBytes(bytes.NewReader(geositeBytes), list)
	switch err {
	case nil:
		var geosite router.GeoSite
		if err := proto.Unmarshal(entryBytes, &geosite); err != nil {
			return nil, err
		}
		return geosite.Domain, nil
	case errCodeNotFound:
		return nil, fmt.Errorf("list %s not found", list)
	case errFailedToReadBytes, errFailedToReadExpectedLenBytes,
		errInvalidGeodataFile, errInvalidGeodataVarintLength:
		var geositeList router.GeoSiteList
		if err := proto.Unmarshal(geositeBytes, &geositeList); err != nil {
			return nil, err
		}
		for _, geosite := range geositeList.GetEntry() {
			if strings.EqualFold(list, geosite.GetCountryCode()) {
				return geosite.Domain, nil
			}
		}
		return nil, fmt.Errorf("list %s not found", list)
	default:
		return nil, err
	}
}

func newMemConservativeLoader() geodata.LoaderImplementation {
	return &memConservativeLoader{make(map[string]*router.GeoIP), make(map[string]*router.GeoSite)}
}

func init() {
	geodata.RegisterGeoDataLoaderImplementationCreator("memconservative", newMemConservativeLoader)
}

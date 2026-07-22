package workload

import (
	"fmt"
	"math/rand"
	"time"

	"github.com/Hetul3/PredictiveCache/internal/core"
)

const (
	TemplateSelectUser core.TemplateID = iota + 1
	TemplateSelectOrdersByUser
	TemplateSelectRecommendationsByUser
	TemplateSelectOrder
	TemplateSelectOrderItems
	TemplateSelectShipment
	TemplateSelectProduct
	TemplateSelectReviews
	TemplateSelectRelatedProducts
	TemplateUpdateUser
	TemplateNoiseLookup
)

type Config struct {
	Seed             int64
	Requests         int
	Sessions         int
	UserPool         int
	OrderPool        int
	ProductPool      int
	UserRouteWeight  int
	OrderRouteWeight int
	ProductWeight    int
	WritePercent     int
	NoisePercent     int
}

type Workload struct {
	Templates map[core.TemplateID]core.Template
	Events    []core.QueryEvent
}

func DefaultConfig() Config {
	return Config{
		Seed:             1,
		Requests:         1000,
		Sessions:         100,
		UserPool:         10000,
		OrderPool:        10000,
		ProductPool:      2000,
		UserRouteWeight:  60,
		OrderRouteWeight: 25,
		ProductWeight:    15,
		WritePercent:     2,
		NoisePercent:     5,
	}
}

func GenerateECommerce(cfg Config) Workload {
	cfg = normalizeConfig(cfg)
	templates := Templates()
	rng := rand.New(rand.NewSource(cfg.Seed))
	events := make([]core.QueryEvent, 0, cfg.Requests*3)
	var eventID uint64

	for request := 0; request < cfg.Requests; request++ {
		sessionID := fmt.Sprintf("session-%03d", rng.Intn(cfg.Sessions))
		requestID := fmt.Sprintf("request-%06d", request)
		if rng.Intn(100) < cfg.NoisePercent {
			eventID = appendEvent(&events, eventID, requestID, sessionID, "GET /search", templates[TemplateNoiseLookup], arg("search_id", request+1))
			continue
		}
		if rng.Intn(100) < cfg.WritePercent {
			eventID = appendEvent(&events, eventID, requestID, sessionID, "POST /users/:id", templates[TemplateUpdateUser], arg("user_id", rng.Intn(cfg.UserPool)+1))
			continue
		}

		roll := rng.Intn(cfg.UserRouteWeight + cfg.OrderRouteWeight + cfg.ProductWeight)
		switch {
		case roll < cfg.UserRouteWeight:
			userID := rng.Intn(cfg.UserPool) + 1
			route := "GET /users/:id"
			eventID = appendEvent(&events, eventID, requestID, sessionID, route, templates[TemplateSelectUser], arg("user_id", userID))
			eventID = appendEvent(&events, eventID, requestID, sessionID, route, templates[TemplateSelectOrdersByUser], arg("user_id", userID))
			eventID = appendEvent(&events, eventID, requestID, sessionID, route, templates[TemplateSelectRecommendationsByUser], arg("user_id", userID))
		case roll < cfg.UserRouteWeight+cfg.OrderRouteWeight:
			orderID := rng.Intn(cfg.OrderPool) + 1
			route := "GET /orders/:id"
			eventID = appendEvent(&events, eventID, requestID, sessionID, route, templates[TemplateSelectOrder], arg("order_id", orderID))
			eventID = appendEvent(&events, eventID, requestID, sessionID, route, templates[TemplateSelectOrderItems], arg("order_id", orderID))
			eventID = appendEvent(&events, eventID, requestID, sessionID, route, templates[TemplateSelectShipment], arg("order_id", orderID))
		default:
			productID := rng.Intn(cfg.ProductPool) + 1
			route := "GET /products/:id"
			eventID = appendEvent(&events, eventID, requestID, sessionID, route, templates[TemplateSelectProduct], arg("product_id", productID))
			eventID = appendEvent(&events, eventID, requestID, sessionID, route, templates[TemplateSelectReviews], arg("product_id", productID))
			eventID = appendEvent(&events, eventID, requestID, sessionID, route, templates[TemplateSelectRelatedProducts], arg("product_id", productID))
		}
	}

	return Workload{Templates: templates, Events: events}
}

func Templates() map[core.TemplateID]core.Template {
	return map[core.TemplateID]core.Template{
		TemplateSelectUser: {
			ID: TemplateSelectUser, Name: "select_user", Operation: core.OpSelect, Cacheable: true,
			ArgNames: []string{"user_id"}, ResultBytes: 512, DBLatency: 8 * time.Millisecond, ExpectedRows: 1,
		},
		TemplateSelectOrdersByUser: {
			ID: TemplateSelectOrdersByUser, Name: "select_orders_by_user", Operation: core.OpSelect, Cacheable: true,
			ArgNames: []string{"user_id"}, ResultBytes: 4096, DBLatency: 18 * time.Millisecond, ExpectedRows: 8,
		},
		TemplateSelectRecommendationsByUser: {
			ID: TemplateSelectRecommendationsByUser, Name: "select_recommendations_by_user", Operation: core.OpSelect, Cacheable: true,
			ArgNames: []string{"user_id"}, ResultBytes: 2048, DBLatency: 15 * time.Millisecond, ExpectedRows: 12,
		},
		TemplateSelectOrder: {
			ID: TemplateSelectOrder, Name: "select_order", Operation: core.OpSelect, Cacheable: true,
			ArgNames: []string{"order_id"}, ResultBytes: 768, DBLatency: 8 * time.Millisecond, ExpectedRows: 1,
		},
		TemplateSelectOrderItems: {
			ID: TemplateSelectOrderItems, Name: "select_order_items", Operation: core.OpSelect, Cacheable: true,
			ArgNames: []string{"order_id"}, ResultBytes: 3072, DBLatency: 16 * time.Millisecond, ExpectedRows: 6,
		},
		TemplateSelectShipment: {
			ID: TemplateSelectShipment, Name: "select_shipment", Operation: core.OpSelect, Cacheable: true,
			ArgNames: []string{"order_id"}, ResultBytes: 1024, DBLatency: 11 * time.Millisecond, ExpectedRows: 1,
		},
		TemplateSelectProduct: {
			ID: TemplateSelectProduct, Name: "select_product", Operation: core.OpSelect, Cacheable: true,
			ArgNames: []string{"product_id"}, ResultBytes: 1024, DBLatency: 9 * time.Millisecond, ExpectedRows: 1,
		},
		TemplateSelectReviews: {
			ID: TemplateSelectReviews, Name: "select_reviews", Operation: core.OpSelect, Cacheable: true,
			ArgNames: []string{"product_id"}, ResultBytes: 8192, DBLatency: 22 * time.Millisecond, ExpectedRows: 20,
		},
		TemplateSelectRelatedProducts: {
			ID: TemplateSelectRelatedProducts, Name: "select_related_products", Operation: core.OpSelect, Cacheable: true,
			ArgNames: []string{"product_id"}, ResultBytes: 4096, DBLatency: 17 * time.Millisecond, ExpectedRows: 10,
		},
		TemplateUpdateUser: {
			ID: TemplateUpdateUser, Name: "update_user", Operation: core.OpWrite, Cacheable: false,
			ArgNames: []string{"user_id"}, ResultBytes: 0, DBLatency: 12 * time.Millisecond,
		},
		TemplateNoiseLookup: {
			ID: TemplateNoiseLookup, Name: "noise_lookup", Operation: core.OpSelect, Cacheable: false,
			ArgNames: []string{"search_id"}, ResultBytes: 1536, DBLatency: 13 * time.Millisecond, ExpectedRows: 3,
		},
	}
}

func normalizeConfig(cfg Config) Config {
	defaults := DefaultConfig()
	if cfg.Seed == 0 {
		cfg.Seed = defaults.Seed
	}
	if cfg.Requests <= 0 {
		cfg.Requests = defaults.Requests
	}
	if cfg.Sessions <= 0 {
		cfg.Sessions = defaults.Sessions
	}
	if cfg.UserPool <= 0 {
		cfg.UserPool = defaults.UserPool
	}
	if cfg.OrderPool <= 0 {
		cfg.OrderPool = defaults.OrderPool
	}
	if cfg.ProductPool <= 0 {
		cfg.ProductPool = defaults.ProductPool
	}
	if cfg.UserRouteWeight <= 0 {
		cfg.UserRouteWeight = defaults.UserRouteWeight
	}
	if cfg.OrderRouteWeight <= 0 {
		cfg.OrderRouteWeight = defaults.OrderRouteWeight
	}
	if cfg.ProductWeight <= 0 {
		cfg.ProductWeight = defaults.ProductWeight
	}
	if cfg.WritePercent < 0 {
		cfg.WritePercent = defaults.WritePercent
	}
	if cfg.NoisePercent < 0 {
		cfg.NoisePercent = defaults.NoisePercent
	}
	return cfg
}

func appendEvent(events *[]core.QueryEvent, eventID uint64, requestID string, sessionID string, route string, tmpl core.Template, args ...core.ArgValue) uint64 {
	*events = append(*events, core.QueryEvent{
		EventID:     eventID + 1,
		RequestID:   requestID,
		SessionID:   sessionID,
		Route:       route,
		TemplateID:  tmpl.ID,
		Operation:   tmpl.Operation,
		Cacheable:   tmpl.Cacheable,
		Args:        args,
		ResultBytes: tmpl.ResultBytes,
		DBLatency:   tmpl.DBLatency,
	})
	return eventID + 1
}

func arg(name string, value int) core.ArgValue {
	return core.ArgValue{Position: 0, Name: name, Value: fmt.Sprintf("%d", value)}
}

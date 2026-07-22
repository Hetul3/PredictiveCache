package predictivecache

import (
	"context"
	"fmt"
)

type contextKey uint8

const (
	sessionIDContextKey contextKey = iota + 1
	routeContextKey
	tenantContextKey
	bindValuesContextKey
	bindValueTypesContextKey
	bindValueRawContextKey
)

type requestMetadata struct {
	SessionID  string
	Route      string
	Tenant     string
	BindValues map[string]string
	BindTypes  map[string]string
	BindRaw    map[string]any
}

// WithSessionID identifies the bounded query history used for transition
// learning and prediction.
func WithSessionID(ctx context.Context, sessionID string) context.Context {
	return context.WithValue(ctx, sessionIDContextKey, sessionID)
}

// WithRoute attaches an application route used to condition predictions.
func WithRoute(ctx context.Context, route string) context.Context {
	return context.WithValue(ctx, routeContextKey, route)
}

// WithTenant attaches a tenant identifier used to isolate predictor contexts.
func WithTenant(ctx context.Context, tenant string) context.Context {
	return context.WithValue(ctx, tenantContextKey, tenant)
}

// WithBindValue provides a request-scoped value that may bind a predicted
// query argument with explicit confidence.
func WithBindValue(ctx context.Context, key string, value any) context.Context {
	existing := requestMetadataFromContext(ctx).BindValues
	existingTypes := requestMetadataFromContext(ctx).BindTypes
	existingRaw := requestMetadataFromContext(ctx).BindRaw
	values := make(map[string]string, len(existing)+1)
	types := make(map[string]string, len(existingTypes)+1)
	raw := make(map[string]any, len(existingRaw)+1)
	for existingKey, existingValue := range existing {
		values[existingKey] = existingValue
	}
	for existingKey, existingValue := range existingRaw {
		raw[existingKey] = cloneRawValue(existingValue)
	}
	for existingKey, existingType := range existingTypes {
		types[existingKey] = existingType
	}
	values[key] = fmt.Sprint(value)
	types[key] = normalizedArgType(value)
	raw[key] = cloneRawValue(value)
	ctx = context.WithValue(ctx, bindValuesContextKey, values)
	ctx = context.WithValue(ctx, bindValueTypesContextKey, types)
	return context.WithValue(ctx, bindValueRawContextKey, raw)
}

func requestMetadataFromContext(ctx context.Context) requestMetadata {
	if ctx == nil {
		return requestMetadata{}
	}
	meta := requestMetadata{}
	if value, ok := ctx.Value(sessionIDContextKey).(string); ok {
		meta.SessionID = value
	}
	if value, ok := ctx.Value(routeContextKey).(string); ok {
		meta.Route = value
	}
	if value, ok := ctx.Value(tenantContextKey).(string); ok {
		meta.Tenant = value
	}
	if values, ok := ctx.Value(bindValuesContextKey).(map[string]string); ok {
		meta.BindValues = make(map[string]string, len(values))
		for key, value := range values {
			meta.BindValues[key] = value
		}
	}
	if types, ok := ctx.Value(bindValueTypesContextKey).(map[string]string); ok {
		meta.BindTypes = make(map[string]string, len(types))
		for key, valueType := range types {
			meta.BindTypes[key] = valueType
		}
	}
	if raw, ok := ctx.Value(bindValueRawContextKey).(map[string]any); ok {
		meta.BindRaw = cloneRawMap(raw)
	}
	return meta
}

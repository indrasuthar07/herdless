// Package herdless is the root of the Herdless Go SDK.
//
// Herdless aims to share one cache refresh among concurrent readers of the
// same key and limit database work when many different keys expire together.
// The package currently exports no API.
package herdless

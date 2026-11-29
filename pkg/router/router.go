// Copyright (c) TFG Co. All Rights Reserved.
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

package router

import (
	"context"
	"math/rand"
	"time"

	"github.com/topfreegames/pitaya/v3/pkg/cluster"
	"github.com/topfreegames/pitaya/v3/pkg/conn/message"
	"github.com/topfreegames/pitaya/v3/pkg/constants"
	"github.com/topfreegames/pitaya/v3/pkg/logger"
	"github.com/topfreegames/pitaya/v3/pkg/protos"
	"github.com/topfreegames/pitaya/v3/pkg/route"
)

// RouteResult contains the result of a single routing decision,
// associating a session key with the chosen target server.
type RouteResult struct {
	SessionKey string
	Server     *cluster.Server
}

// RouteTable holds a consistent snapshot of servers for a given server type,
// obtained in a single service-discovery call. All routing decisions made
// through the table share the same snapshot, avoiding races between bound
// and unbound lookups when the cluster topology changes.
type RouteTable struct {
	svType  string
	servers map[string]*cluster.Server
	router  *Router
}

// SnapshotRoute takes a single snapshot of the servers for svType from
// service discovery and returns a RouteTable that guarantees consistent
// routing for both bound and unbound users.
func (r *Router) SnapshotRoute(svType string) (*RouteTable, error) {
	if r.serviceDiscovery == nil {
		return nil, constants.ErrServiceDiscoveryNotInitialized
	}
	servers, err := r.serviceDiscovery.GetServersByType(svType)
	if err != nil {
		return nil, err
	}
	return &RouteTable{
		svType:  svType,
		servers: servers,
		router:  r,
	}, nil
}

// RouteBound routes a bound user (one with a session key / UID) to its
// backend using the table's snapshot. When a custom routing function is
// registered for the server type it is invoked with the snapshot servers;
// otherwise the default random route is used.
func (rt *RouteTable) RouteBound(
	ctx context.Context,
	rpcType protos.RPCType,
	rtRoute *route.Route,
	msg *message.Message,
) (*RouteResult, error) {
	if rpcType == protos.RPCType_User {
		sv := rt.router.defaultRoute(rt.servers)
		return &RouteResult{SessionKey: "", Server: sv}, nil
	}

	routeFunc, ok := rt.router.routesMap[rt.svType]
	if !ok {
		logger.Log.Debugf("no specific route for svType: %s, using default route", rt.svType)
		sv := rt.router.defaultRoute(rt.servers)
		return &RouteResult{SessionKey: "", Server: sv}, nil
	}

	sv, err := routeFunc(ctx, rtRoute, msg.Data, rt.servers)
	if err != nil {
		return nil, err
	}
	return &RouteResult{SessionKey: "", Server: sv}, nil
}

// RouteUnbound routes an unbound (guest) user using the table's snapshot
// via the default random-route strategy, ensuring it picks from the same
// server set as RouteBound.
func (rt *RouteTable) RouteUnbound() *RouteResult {
	sv := rt.router.defaultRoute(rt.servers)
	return &RouteResult{SessionKey: "", Server: sv}
}

// Servers returns the snapshot of servers held by the table (read-only).
func (rt *RouteTable) Servers() map[string]*cluster.Server {
	return rt.servers
}

// SvType returns the server type this table was created for.
func (rt *RouteTable) SvType() string {
	return rt.svType
}

// Router struct
type Router struct {
	serviceDiscovery cluster.ServiceDiscovery
	routesMap        map[string]RoutingFunc
}

// RoutingFunc defines a routing function
type RoutingFunc func(
	ctx context.Context,
	route *route.Route,
	payload []byte,
	servers map[string]*cluster.Server,
) (*cluster.Server, error)

// New returns the router
func New() *Router {
	return &Router{
		routesMap: make(map[string]RoutingFunc),
	}
}

// SetServiceDiscovery sets the sd client
func (r *Router) SetServiceDiscovery(sd cluster.ServiceDiscovery) {
	r.serviceDiscovery = sd
}

func (r *Router) defaultRoute(
	servers map[string]*cluster.Server,
) *cluster.Server {
	srvList := make([]*cluster.Server, 0)
	s := rand.NewSource(time.Now().Unix())
	rnd := rand.New(s)
	for _, v := range servers {
		srvList = append(srvList, v)
	}
	server := srvList[rnd.Intn(len(srvList))]
	return server
}

// Route gets the right server to use in the call
func (r *Router) Route(
	ctx context.Context,
	rpcType protos.RPCType,
	svType string,
	route *route.Route,
	msg *message.Message,
) (*cluster.Server, error) {
	if r.serviceDiscovery == nil {
		return nil, constants.ErrServiceDiscoveryNotInitialized
	}
	serversOfType, err := r.serviceDiscovery.GetServersByType(svType)
	if err != nil {
		return nil, err
	}
	if rpcType == protos.RPCType_User {
		server := r.defaultRoute(serversOfType)
		return server, nil
	}
	routeFunc, ok := r.routesMap[svType]
	if !ok {
		logger.Log.Debugf("no specific route for svType: %s, using default route", svType)
		server := r.defaultRoute(serversOfType)
		return server, nil
	}
	return routeFunc(ctx, route, msg.Data, serversOfType)
}

// AddRoute adds a routing function to a server type
func (r *Router) AddRoute(
	serverType string,
	routingFunction RoutingFunc,
) {
	if _, ok := r.routesMap[serverType]; ok {
		logger.Log.Warnf("overriding the route to svType %s", serverType)
	}
	r.routesMap[serverType] = routingFunction
}

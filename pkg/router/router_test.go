package router

import (
	"context"
	"errors"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/assert"
	"github.com/topfreegames/pitaya/v3/pkg/cluster"
	"github.com/topfreegames/pitaya/v3/pkg/cluster/mocks"
	"github.com/topfreegames/pitaya/v3/pkg/conn/message"
	"github.com/topfreegames/pitaya/v3/pkg/constants"
	"github.com/topfreegames/pitaya/v3/pkg/protos"
	"github.com/topfreegames/pitaya/v3/pkg/route"
)

var (
	serverID   = "id"
	serverType = "serverType"
	frontend   = true
	server     = cluster.NewServer(serverID, serverType, frontend)
	servers    = map[string]*cluster.Server{
		serverID: server,
	}

	serverID2  = "id2"
	server2    = cluster.NewServer(serverID2, serverType, frontend)
	serversTwo = map[string]*cluster.Server{
		serverID:  server,
		serverID2: server2,
	}

	routingFunction = func(
		ctx context.Context,
		route *route.Route,
		payload []byte,
		servers map[string]*cluster.Server,
	) (*cluster.Server, error) {
		return server, nil
	}
)

var routerTables = map[string]struct {
	server     *cluster.Server
	serverType string
	rpcType    protos.RPCType
	err        error
}{
	"test_server_has_route_func":   {server, serverType, protos.RPCType_Sys, nil},
	"test_server_use_default_func": {server, "notRegisteredType", protos.RPCType_Sys, nil},
	"test_user_use_default_func":   {server, serverType, protos.RPCType_User, nil},
	"test_error_on_service_disc":   {nil, serverType, protos.RPCType_Sys, errors.New("sd error")},
}

var addRouteRouterTables = map[string]struct {
	serverType string
}{
	"test_overrige_server_type": {serverType},
	"test_new_server_type":      {"notRegisteredType"},
}

func TestNew(t *testing.T) {
	t.Parallel()
	router := New()
	assert.NotNil(t, router)
}

func TestDefaultRoute(t *testing.T) {
	t.Parallel()

	router := New()

	retServer := router.defaultRoute(servers)
	assert.Equal(t, server, retServer)
}

func TestRoute(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	route := route.NewRoute(serverType, "service", "method")

	for name, table := range routerTables {
		t.Run(name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			mockServiceDiscovery := mocks.NewMockServiceDiscovery(ctrl)
			mockServiceDiscovery.EXPECT().
				GetServersByType(table.serverType).
				Return(servers, table.err)

			router := New()
			router.AddRoute(serverType, routingFunction)
			router.SetServiceDiscovery(mockServiceDiscovery)

			retServer, err := router.Route(ctx, table.rpcType, table.serverType, route, &message.Message{
				Data: []byte{0x01},
			})
			assert.Equal(t, table.server, retServer)
			assert.Equal(t, table.err, err)
		})
	}
}

func TestAddRoute(t *testing.T) {
	t.Parallel()

	for name, table := range addRouteRouterTables {
		t.Run(name, func(t *testing.T) {
			router := New()
			router.AddRoute(table.serverType, routingFunction)

			assert.NotNil(t, router.routesMap[table.serverType])
			assert.Nil(t, router.routesMap["anotherServerType"])
		})
	}
}

func TestRouteFailIfNullServiceDiscovery(t *testing.T) {
	t.Parallel()

	router := New()
	_, err := router.Route(context.Background(), protos.RPCType_Sys, serverType, route.NewRoute(serverType, "service", "method"), &message.Message{
		Data: []byte{0x01},
	})
	assert.Equal(t, constants.ErrServiceDiscoveryNotInitialized, err)
}

// --- RouteTable / SnapshotRoute tests ---

func TestSnapshotRouteFailIfNullServiceDiscovery(t *testing.T) {
	t.Parallel()

	router := New()
	rt, err := router.SnapshotRoute(serverType)
	assert.Nil(t, rt)
	assert.Equal(t, constants.ErrServiceDiscoveryNotInitialized, err)
}

func TestSnapshotRouteReturnsTableWithServers(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	mockSD := mocks.NewMockServiceDiscovery(ctrl)
	mockSD.EXPECT().GetServersByType(serverType).Return(serversTwo, nil)

	router := New()
	router.SetServiceDiscovery(mockSD)

	rt, err := router.SnapshotRoute(serverType)
	assert.NoError(t, err)
	assert.NotNil(t, rt)
	assert.Equal(t, serverType, rt.SvType())
	assert.Len(t, rt.Servers(), 2)
	assert.Contains(t, rt.Servers(), serverID)
	assert.Contains(t, rt.Servers(), serverID2)
}

func TestSnapshotRoutePropagatesError(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	mockSD := mocks.NewMockServiceDiscovery(ctrl)
	mockSD.EXPECT().GetServersByType(serverType).Return(nil, errors.New("etcd down"))

	router := New()
	router.SetServiceDiscovery(mockSD)

	rt, err := router.SnapshotRoute(serverType)
	assert.Error(t, err)
	assert.Nil(t, rt)
}

func TestRouteTable_RouteBound_UsesCustomFunc(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	mockSD := mocks.NewMockServiceDiscovery(ctrl)
	mockSD.EXPECT().GetServersByType(serverType).Return(serversTwo, nil)

	router := New()
	router.SetServiceDiscovery(mockSD)
	router.AddRoute(serverType, routingFunction)

	rt, err := router.SnapshotRoute(serverType)
	assert.NoError(t, err)

	ctx := context.Background()
	r := route.NewRoute(serverType, "svc", "method")
	msg := &message.Message{Data: []byte{0x01}}

	result, err := rt.RouteBound(ctx, protos.RPCType_Sys, r, msg)
	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.Equal(t, server, result.Server)
}

func TestRouteTable_RouteBound_UsesDefaultWhenNoCustomFunc(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	mockSD := mocks.NewMockServiceDiscovery(ctrl)
	mockSD.EXPECT().GetServersByType(serverType).Return(servers, nil)

	router := New()
	router.SetServiceDiscovery(mockSD)

	rt, err := router.SnapshotRoute(serverType)
	assert.NoError(t, err)

	ctx := context.Background()
	r := route.NewRoute(serverType, "svc", "method")
	msg := &message.Message{Data: []byte{0x01}}

	result, err := rt.RouteBound(ctx, protos.RPCType_Sys, r, msg)
	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.Equal(t, server, result.Server) // only one server
}

func TestRouteTable_RouteBound_UserTypeUsesDefault(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	mockSD := mocks.NewMockServiceDiscovery(ctrl)
	mockSD.EXPECT().GetServersByType(serverType).Return(servers, nil)

	router := New()
	router.SetServiceDiscovery(mockSD)
	router.AddRoute(serverType, routingFunction)

	rt, err := router.SnapshotRoute(serverType)
	assert.NoError(t, err)

	ctx := context.Background()
	r := route.NewRoute(serverType, "svc", "method")
	msg := &message.Message{Data: []byte{0x01}}

	result, err := rt.RouteBound(ctx, protos.RPCType_User, r, msg)
	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.Equal(t, server, result.Server)
}

func TestRouteTable_RouteUnbound_UsesDefault(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	mockSD := mocks.NewMockServiceDiscovery(ctrl)
	mockSD.EXPECT().GetServersByType(serverType).Return(servers, nil)

	router := New()
	router.SetServiceDiscovery(mockSD)

	rt, err := router.SnapshotRoute(serverType)
	assert.NoError(t, err)

	result := rt.RouteUnbound()
	assert.NotNil(t, result)
	assert.NotNil(t, result.Server)
	assert.Equal(t, server, result.Server)
}

// TestRouteTable_ConsistentSnapshot verifies that once a RouteTable is
// created, RouteBound and RouteUnbound operate on the same server set
// even if the underlying service discovery would return a different set.
func TestRouteTable_ConsistentSnapshot(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	mockSD := mocks.NewMockServiceDiscovery(ctrl)

	// The snapshot is taken once with serversTwo
	mockSD.EXPECT().GetServersByType(serverType).Return(serversTwo, nil)

	router := New()
	router.SetServiceDiscovery(mockSD)

	rt, err := router.SnapshotRoute(serverType)
	assert.NoError(t, err)
	assert.Len(t, rt.Servers(), 2)

	// Both RouteBound and RouteUnbound use rt.servers (the snapshot).
	// The key assertion: the table still has 2 servers regardless of
	// what SD would return later.
	assert.Len(t, rt.Servers(), 2)

	ctx := context.Background()
	r := route.NewRoute(serverType, "svc", "method")
	msg := &message.Message{Data: []byte{0x01}}

	boundResult, err := rt.RouteBound(ctx, protos.RPCType_Sys, r, msg)
	assert.NoError(t, err)
	assert.NotNil(t, boundResult.Server)
	assert.Contains(t, []string{serverID, serverID2}, boundResult.Server.ID)

	unboundResult := rt.RouteUnbound()
	assert.NotNil(t, unboundResult.Server)
	assert.Contains(t, []string{serverID, serverID2}, unboundResult.Server.ID)

	// The snapshot is unchanged after both calls
	assert.Len(t, rt.Servers(), 2)
}

// TestRouteTable_NoSnapshotLeak verifies that two separate snapshots
// are independent: changing the SD result between snapshots does not
// affect the earlier table.
func TestRouteTable_NoSnapshotLeak(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	mockSD := mocks.NewMockServiceDiscovery(ctrl)

	// First snapshot: 1 server
	gomock.InOrder(
		mockSD.EXPECT().GetServersByType(serverType).Return(servers, nil),
		// Second snapshot: 2 servers (simulates scale-up)
		mockSD.EXPECT().GetServersByType(serverType).Return(serversTwo, nil),
	)

	router := New()
	router.SetServiceDiscovery(mockSD)

	rt1, err := router.SnapshotRoute(serverType)
	assert.NoError(t, err)
	assert.Len(t, rt1.Servers(), 1)

	rt2, err := router.SnapshotRoute(serverType)
	assert.NoError(t, err)
	assert.Len(t, rt2.Servers(), 2)

	// rt1 must still have exactly 1 server (snapshot isolation)
	assert.Len(t, rt1.Servers(), 1)
}

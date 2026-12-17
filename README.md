# LaissezCloud system source

Build it with `./lc build` from the root of the experiments repository (https://github.com/LaissezCloud/lfc-nsdi27-artifact), which contains this repository as its submodule `laissezcloud/`.

| path | component |
|---|---|
| `apps/lfc-scheduler/` | the LaissezCloud market (order books per resource, hierarchical type trees, scoped OCO orders, price propagation; `pkg/matchingo/` is a modified MIT-licensed matching engine). REST API in `pkg/rest/api/`, described in `api/market-api.yaml`. `-scaleTest` mode for the scalability experiment, there also with the order books of a tree in one array (`-arrayTree`). `LFC_MAX_BID_INCREASE` caps bid increases (`pkg/rest/api/bid_clamp.go`). |
| `econadapter/` | the EconAdapter: the EconAgent a tenant embeds (Go package `ea`), which trades on the market with the price function the tenant supplies; its own Go module |
| `inframap/` | the InfraMap: the operator's counterpart of the EconAdapter (Go package `madcim`), which offers the operator's nodes on the market at the prices of an operator policy; its own Go module |

The tenants, the operator agent, the FCFS and FCFS-P baselines and the deployment files of the
evaluation are in `evaluation/` of the artifact repository.

Each of the three Go modules builds and tests on its own (Go 1.25), e.g.:

```bash
$ cd apps/lfc-scheduler && go build ./... && go test ./...
$ cd econadapter && go test ./...
$ cd inframap && go build ./...
```

The market's image (the `lfc` image of `./lc build`):

```bash
$ docker build -t lfc-scheduler apps/lfc-scheduler
```

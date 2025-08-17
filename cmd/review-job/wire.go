//go:build wireinject
// +build wireinject

// The build tag makes sure the stub is not built in the final build.

package main

import (
	"github.com/yygqzzk/review-job/internal/biz"
	"github.com/yygqzzk/review-job/internal/conf"
	"github.com/yygqzzk/review-job/internal/data"
	"github.com/yygqzzk/review-job/internal/server"
	"github.com/yygqzzk/review-job/internal/service"

	"github.com/go-kratos/kratos/v2"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/google/wire"
	"github.com/yygqzzk/review-job/internal/job"
)

// wireApp init kratos application.
func wireApp(*conf.Server, *conf.Data, *conf.Kafka, *conf.Elasticsearch, log.Logger) (*kratos.App, func(), error) {
	panic(wire.Build(server.ProviderSet, data.ProviderSet, biz.ProviderSet, service.ProviderSet, job.ProviderSet, newApp))
}

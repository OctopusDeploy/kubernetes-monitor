package commands

import (
	"context"
	"log/slog"

	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/kube"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/octopusdeploy/kubernetes-monitor/internal/cluster"
	"github.com/octopusdeploy/kubernetes-monitor/internal/crypto"
	pb "github.com/octopusdeploy/kubernetes-monitor/internal/protos"
)

const name = "github.com/octopusdeploy/kubernetes-monitor/internal/commands"

var tracer = otel.Tracer(name)

func (c *CommandHandler) handleUpdateDesiredResourcesCommand(command *pb.UpdateDesiredResourcesCommand) error {
	ctx, span := tracer.Start(context.TODO(), "CommandHandler.handleUpdateDesiredResourcesCommand")
	defer span.End()

	c.Logger.
		With(slog.Any("ApplicationInstanceId", command.ApplicationInstanceId)).
		With(slog.Int("DesiredResourceCount", len(command.DesiredResources))).
		Debug("Received update to desired resources")

	target, err := c.Targets.EnsureTarget(ctx, command.ClusterId.FromProto())
	if err != nil {
		return err
	}

	span.AddEvent(
		"Updating desired resources",
		trace.WithAttributes(attribute.String("applicationInstanceId", command.GetApplicationInstanceId().GetValue())),
	)
	span.SetAttributes(attribute.Int("desiredResourceCount", len(command.DesiredResources)))
	applicationInstanceId := command.ApplicationInstanceId.FromProto()
	desiredResources := map[kube.ResourceKey]*cluster.DesiredResource{}
	for _, updatedResource := range command.DesiredResources {
		newDesiredResource := updatedResource.ToClusterDesiredResourceForVersion(command.Version)
		resourceKey := newDesiredResource.ResourceKey()
		desiredResources[resourceKey] = newDesiredResource
	}

	return target.MergeDesiredResources(
		ctx,
		applicationInstanceId,
		desiredResources,
		crypto.HashSalt(command.HashSalt),
	)
}

func (c *CommandHandler) handleReplaceDesiredResourcesCommand(command *pb.ReplaceDesiredResourcesCommand) error {
	ctx, span := tracer.Start(context.TODO(), "CommandHandler.handleReplaceDesiredResourcesCommand")
	defer span.End()

	c.Logger.
		With(slog.Any("ApplicationInstanceId", command.ApplicationInstanceId)).
		With(slog.Int("DesiredResourceCount", len(command.DesiredResources))).
		Debug("Received complete desired resource list")

	target, err := c.Targets.EnsureTarget(ctx, command.ClusterId.FromProto())
	if err != nil {
		return err
	}

	span.AddEvent(
		"Replacing desired resources",
		trace.WithAttributes(attribute.String("applicationInstanceId", command.GetApplicationInstanceId().GetValue())),
	)
	span.SetAttributes(attribute.Int("desiredResourceCount", len(command.DesiredResources)))
	applicationInstanceId := command.ApplicationInstanceId.FromProto()
	desiredResources := map[kube.ResourceKey]*cluster.DesiredResource{}
	for _, updatedResource := range command.DesiredResources {
		newDesiredResource := updatedResource.ToClusterDesiredResource()
		resourceKey := newDesiredResource.ResourceKey()
		desiredResources[resourceKey] = newDesiredResource
	}

	return target.ReplaceDesiredResources(
		ctx,
		applicationInstanceId,
		desiredResources,
		crypto.HashSalt(command.HashSalt),
	)
}

func (c *CommandHandler) handlePruneOtherVersionsCommand(command *pb.PruneOtherVersionsCommand) error {
	c.Logger.With(slog.Any("ApplicationInstanceId", command.ApplicationInstanceId)).
		Debug("Received request to prune desired resources")

	target, err := c.Targets.GetTarget(c.context, command.ClusterId.FromProto())
	if err != nil {
		return err
	}

	return target.DeleteDesiredResourcesExceptForVersion(
		c.context,
		command.ApplicationInstanceId.FromProto(),
		command.Version.FromProto())
}

func (c *CommandHandler) handleDeleteDesiredResourcesCommand(command *pb.DeleteDesiredResourcesCommand) error {
	c.Logger.With(slog.Any("ApplicationInstanceId", command.ApplicationInstanceId)).
		With(slog.Int("ResourceCount", len(command.ResourceIds))).
		Debug("Received request to prune specific desired resources")

	target, err := c.Targets.GetTarget(c.context, command.ClusterId.FromProto())
	if err != nil {
		return err
	}

	resourceIds := make([]cluster.DesiredResourceId, len(command.ResourceIds))
	for i, id := range command.ResourceIds {
		resourceIds[i] = id.FromProto()
	}

	return target.DeleteDesiredResources(c.context, command.ApplicationInstanceId.FromProto(), resourceIds)
}

package domain

import (
	"github.com/emorydu/euber/services/trip-service/pkg/types"
	pb "github.com/emorydu/euber/shared/proto/trip"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

type RideFareModel struct {
	ID                primitive.ObjectID     `bson:"_id,omitempty"`
	UserID            string                 `bson:"userID"`
	PackageSlug       string                 `bson:"packageSlug"` // van, luxury, sedan
	TotalPriceInCents float64                `bson:"totalPriceInCents"`
	Route             *types.OsrmApiResponse `bson:"route"`
}

func (r *RideFareModel) ToProto() *pb.RideFare {
	return &pb.RideFare{
		Id:                r.ID.Hex(),
		UserId:            r.UserID,
		PackageSlug:       r.PackageSlug,
		TotalPriceInCents: r.TotalPriceInCents,
	}
}

func ToRideFaresProto(fares []*RideFareModel) []*pb.RideFare {
	var protoFares []*pb.RideFare
	for _, f := range fares {
		protoFares = append(protoFares, f.ToProto())
	}

	return protoFares
}

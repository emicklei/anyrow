package anyrow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"

	"github.com/emicklei/anyrow/pb"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

var defaultFilterLimit = 1000

func fetchValues(ctx context.Context, conn Querier, metaSet *pb.RowSet, filter fetchFilter, collector valueCollector) error {
	// get values
	qb := new(strings.Builder)
	qb.WriteString("SELECT ")
	for i, each := range metaSet.ColumnSchemas {
		if i > 0 {
			qb.WriteRune(',')
		}
		fmt.Fprintf(qb, "%q", each.Name)
	}
	qb.WriteString(" FROM ")
	qb.WriteString(metaSet.SchemaName)
	qb.WriteRune('.')
	qb.WriteString(metaSet.TableName)
	qb.WriteString(" WHERE ")
	filter.whereOn(qb)
	if !filter.pkv.hasValues() {
		filter.limitOn(qb)
	}
	sql := qb.String()
	slog.Debug("fetchValues", "sql", sql, "params", filter.pkv.parameterValues())
	dbrows, err := conn.Query(ctx, qb.String(), filter.pkv.parameterValues()...) // parameterValues can be empty
	if err != nil {
		return err
	}
	defer dbrows.Close()

	// Create a slice of interface{} to hold the pointers to the values.
	// The types of the pointers are determined by the column types.
	values := make([]interface{}, len(metaSet.ColumnSchemas))
	for i, cs := range metaSet.ColumnSchemas {
		// Just guessing the types for now ; TODO
		switch cs.TypeName {
		case "varchar", "text", "char":
			values[i] = new(pgtype.Text)
		case "integer", "smallint", "bigint", "int64":
			values[i] = new(pgtype.Int8)
		case "double precision", "real":
			values[i] = new(pgtype.Float8)
		case "boolean":
			values[i] = new(pgtype.Bool)
		case "uuid":
			values[i] = new(pgtype.UUID)
		case "numeric":
			values[i] = new(pgtype.Numeric)
		default:
			values[i] = new(interface{})
		}
	}

	for dbrows.Next() {
		if err := dbrows.Scan(values...); err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) {
				fmt.Println(pgErr.Message) // => syntax error at end of input
				fmt.Println(pgErr.Code)    // => 42601
			}
			return err
		}
		collector.nextRow(len(values))
		for i, v := range values {
			switch val := v.(type) {
			case *pgtype.Text:
				if val != nil && val.Valid {
					collector.storeString(i, val.String)
				}
			case *pgtype.Int8:
				if val != nil && val.Valid {
					collector.storeInt64(i, val.Int64)
				}
			case *pgtype.Float8:
				if val != nil && val.Valid {
					f := val.Float64
					tn := metaSet.ColumnSchemas[i].TypeName
					if tn == "double precision" {
						if f > math.MaxFloat32 {
							collector.storeString(i, fmt.Sprintf("%f", f))
						} else {
							collector.storeFloat32(i, float32(f))
						}
					} else {
						collector.storeFloat32(i, float32(f))
					}
				}
			case *pgtype.Bool:
				if val != nil && val.Valid {
					collector.storeBool(i, val.Bool)
				}
			case *pgtype.UUID:
				if val != nil {
					collector.storeString(i, _UUIDToString(val.Bytes))
				}
			case *pgtype.Numeric:
				if val != nil {
					data, _ := json.Marshal(val)
					collector.storeString(i, string(data))
				}
			case *interface{}:
				if val != nil && *val != nil {
					collector.storeDefault(i, *val)
				}
			default:
				slog.Debug("[anyrow] unhandled pointer type", "value", v, "value.type", fmt.Sprintf("%T", v))
			}
		}
	}
	return nil
}

// _UUIDToString returns format xxxx-yyyy-zzzz-rrrr-tttt
func _UUIDToString(src [16]uint8) string {
	return fmt.Sprintf("%x-%x-%x-%x-%x", src[0:4], src[4:6], src[6:8], src[8:10], src[10:16])
}

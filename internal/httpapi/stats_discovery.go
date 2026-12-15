package httpapi

import (
	"maps"
	"net/http"
	"slices"
)

func (s *server) registerStatsDiscovery() error {
	aggregate := object{}
	for _, section := range statsSections {
		data := statsSectionSchema(section)
		optional := section == "users" || section == "motion" || section == "cameras" || section == "recordings"
		contract := s.statsContract(section, discoveryObject(object{section: data}, section), optional)
		if err := s.registerEndpointDiscovery(statsPath+"/"+section, http.MethodGet, contract); err != nil {
			return err
		}
		// Missing collectors yield 353 on their own route, null in the aggregate.
		if optional {
			data = maps.Clone(data)
			data["type"] = []string{"object", "null"}
		}
		aggregate[section] = data
	}
	return s.registerEndpointDiscovery(statsPath, http.MethodGet, s.statsContract("", discoveryObject(aggregate, statsSections...), false))
}

func (s *server) statsContract(section string, data object, optional bool) endpointContract {
	summary := "Статистика Go-сервиса (только для администраторов)"
	if section != "" {
		summary += ": " + section
	}
	codes := []string{"167", "170", "177", "186", "321"}
	period := section == "" || section == "motion"
	if period {
		codes = append(codes, "066")
	}
	if optional {
		codes = append(codes, "353")
	}
	shape := s.discoveryOperation(summary, "000", data, codes...)
	if period {
		shape["query"] = object{"period": object{"required": false, "schema": object{
			"type": "integer", "minimum": 1, "maximum": 168, "default": 24, "description": "Период статистики движения в часах.",
		}}}
	}
	return endpointContract{access: discoveryAdmin, shape: shape}
}

func statsSectionSchema(section string) object {
	fields := func(props object) object { return discoveryObject(props, slices.Sorted(maps.Keys(props))...) }
	integer, number := object{"type": "integer"}, object{"type": "number"}
	unavailable := object{"type": "null"}
	empty := object{"type": "object", "maxProperties": 0}
	counts := object{"type": "object", "additionalProperties": integer}
	switch section {
	case "system":
		return fields(object{
			"cpu_percent": object{"type": []string{"number", "null"}, "description": "Оценка загрузки Go runtime, не всего хоста."},
			"memory":      fields(object{"used_mb": number}), "disk": empty, "network": empty, "uptime_seconds": integer,
		})
	case "streams":
		data := fields(object{"active_streams": fields(object{
			"hls": integer, "webrtc": integer, "legacy": unavailable, "fmp4": integer, "total": integer,
		}), "total_clients": integer})
		data["description"] = "Итоги этого процесса учитывают активные HTTP-ответы live fMP4, подключённые WebRTC-пиры и эпизоды live HLS, а не уникальных пользователей. HLS: пара камеры и сессии или ссылки доступа, успешная выдача сегмента менее 30 секунд назад, максимум 4096 эпизодов."
		return data
	case "cameras":
		return fields(object{"total": integer, "enabled": integer, "disabled": integer, "onvif_enabled": integer,
			"ptz_enabled": integer, "recording_enabled": integer, "ingest": unavailable})
	case "recordings":
		return fields(object{"total_recordings": integer, "total_size_gb": number, "total_size_bytes": integer})
	case "motion":
		return fields(object{"total_events": integer, "events_by_object": counts, "avg_confidence": number,
			"license_plates_detected": integer, "period_hours": integer,
			"top_cameras": object{"type": "array", "items": fields(object{"cam_id": integer, "events": integer})}})
	case "users":
		return fields(object{"total_users": integer, "active_sessions": integer, "active_shares": integer})
	case "errors":
		return fields(object{"errors_by_type": counts, "http_4xx": integer, "http_5xx": integer,
			"rtsp_failures": unavailable, "onvif_failures": unavailable})
	case "performance":
		window := fields(object{"count": integer, "avg_ms": number, "min_ms": number, "max_ms": number})
		return fields(object{"endpoints": object{"type": "object", "additionalProperties": window}, "snapshots": empty})
	default:
		panic("missing stats discovery contract: " + section)
	}
}

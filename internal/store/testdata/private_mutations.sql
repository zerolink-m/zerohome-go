-- CREATE TABLE subset in FK order, without source AUTO_INCREMENT counters.
-- Source schema SHA256: 7d20c4474ecdcc724be31ed839bbddb438af64dddef39157bcf93ab3c159e5a9
CREATE TABLE `users` (
  `id` int NOT NULL AUTO_INCREMENT,
  `name` varchar(64) NOT NULL,
  `surname` varchar(64) NOT NULL,
  `email` varchar(255) NOT NULL,
  `password` varchar(255) NOT NULL,
  `role` enum('admin','user') NOT NULL DEFAULT 'user',
  `updated_at` bigint NOT NULL,
  `added_at` bigint NOT NULL,
  `allow_record` smallint DEFAULT NULL,
  `push` enum('telegram') DEFAULT NULL,
  `push_metadata` json DEFAULT NULL,
  `allow_tuya_local` smallint DEFAULT NULL,
  `motion_detection_allowed` smallint NOT NULL DEFAULT '0',
  `local_connections_allowed` tinyint(1) NOT NULL DEFAULT '0',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_users_email` (`email`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE `connections` (
  `id` int NOT NULL AUTO_INCREMENT,
  `uid` int NOT NULL,
  `provider` varchar(64) NOT NULL,
  `name` varchar(255) NOT NULL,
  `meta` json NOT NULL,
  `enabled` smallint NOT NULL DEFAULT '1',
  `last_synced_at` bigint DEFAULT NULL,
  `last_sync_error` text,
  `added_at` bigint NOT NULL,
  `updated_at` bigint NOT NULL,
  `status` varchar(32) NOT NULL DEFAULT 'unknown',
  `last_checked_at` bigint DEFAULT NULL,
  `sync_revision` bigint NOT NULL DEFAULT '0',
  PRIMARY KEY (`id`),
  KEY `ix_connections_uid` (`uid`),
  CONSTRAINT `connections_ibfk_1` FOREIGN KEY (`uid`) REFERENCES `users` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE `connection_credentials` (
  `connection_id` int NOT NULL,
  `credentials` json NOT NULL,
  `updated_at` bigint NOT NULL,
  PRIMARY KEY (`connection_id`),
  CONSTRAINT `connection_credentials_ibfk_1` FOREIGN KEY (`connection_id`) REFERENCES `connections` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE `switches` (
  `id` int NOT NULL AUTO_INCREMENT,
  `owner` int NOT NULL,
  `name` varchar(255) NOT NULL DEFAULT '',
  `enabled` smallint NOT NULL DEFAULT '0',
  `notify` smallint NOT NULL DEFAULT '0',
  `control_protocol` varchar(255) DEFAULT NULL,
  `control_metadata` json DEFAULT NULL,
  `state` smallint NOT NULL DEFAULT '0',
  `state_updated_at` bigint NOT NULL,
  `updated_at` bigint NOT NULL,
  `added_at` bigint NOT NULL,
  `added_by` enum('user','auto') NOT NULL DEFAULT 'user',
  `connection_id` int DEFAULT NULL,
  `external_id` varchar(255) DEFAULT NULL,
  `is_main` smallint NOT NULL DEFAULT '0',
  `parent` int DEFAULT NULL,
  `external_switch_channel` varchar(128) DEFAULT NULL,
  `last_used` bigint DEFAULT NULL,
  `last_used_by` int DEFAULT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_switches_connection_external_channel` (`connection_id`,`external_id`,`external_switch_channel`),
  KEY `ix_switches_ownuser` (`owner`),
  KEY `ix_switches_connection_id` (`connection_id`),
  KEY `ix_switches_parent` (`parent`),
  KEY `fk_switches_last_used_by` (`last_used_by`),
  CONSTRAINT `fk_switches_last_used_by` FOREIGN KEY (`last_used_by`) REFERENCES `users` (`id`) ON DELETE SET NULL,
  CONSTRAINT `switches_ibfk_1` FOREIGN KEY (`owner`) REFERENCES `users` (`id`) ON DELETE CASCADE,
  CONSTRAINT `switches_ibfk_2` FOREIGN KEY (`connection_id`) REFERENCES `connections` (`id`) ON DELETE CASCADE,
  CONSTRAINT `switches_ibfk_3` FOREIGN KEY (`parent`) REFERENCES `switches` (`id`) ON DELETE CASCADE,
  CONSTRAINT `ck_switches_added_by_consistency` CHECK ((((`added_by` = _utf8mb4'user') and (`connection_id` is null) and (`external_id` is null) and (`external_switch_channel` is null) and (`is_main` = 0) and (`parent` is null)) or ((`added_by` = _utf8mb4'auto') and (`connection_id` is not null) and (`external_id` is not null) and (((`is_main` = 1) and (`parent` is null) and (`external_switch_channel` is null)) or ((`is_main` = 0) and (`parent` is not null) and (`external_switch_channel` is not null))))))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE `connection_resources` (
  `id` int NOT NULL AUTO_INCREMENT,
  `connection_id` int NOT NULL,
  `external_id` varchar(255) NOT NULL,
  `resource_type` varchar(64) NOT NULL,
  `name` varchar(255) NOT NULL,
  `capabilities` json NOT NULL,
  `attributes` json NOT NULL,
  `available` smallint NOT NULL DEFAULT '1',
  `first_seen_at` bigint NOT NULL,
  `last_seen_at` bigint NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_connection_resource` (`connection_id`,`resource_type`,`external_id`),
  CONSTRAINT `connection_resources_ibfk_1` FOREIGN KEY (`connection_id`) REFERENCES `connections` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE `cams` (
  `id` int NOT NULL AUTO_INCREMENT,
  `owner` int NOT NULL,
  `enabled` smallint NOT NULL DEFAULT '0',
  `protocol` varchar(255) DEFAULT NULL,
  `address` varchar(255) DEFAULT NULL,
  `port` int NOT NULL,
  `username` varchar(255) NOT NULL,
  `password` varchar(255) NOT NULL,
  `control_protocol` enum('onvif') DEFAULT NULL,
  `control_address` varchar(255) DEFAULT NULL,
  `control_port` int DEFAULT NULL,
  `control_username` varchar(255) DEFAULT NULL,
  `control_password` varchar(255) DEFAULT NULL,
  `updated_at` bigint NOT NULL,
  `added_at` bigint NOT NULL,
  `path` varchar(255) NOT NULL DEFAULT '',
  `name` varchar(255) NOT NULL DEFAULT '',
  `record` smallint NOT NULL DEFAULT '0',
  `record_type` enum('local') DEFAULT NULL,
  `record_metadata` json DEFAULT NULL,
  `notify` smallint NOT NULL DEFAULT '0',
  `onvif_enabled` smallint NOT NULL DEFAULT '0',
  `onvif_snapshot_enabled` smallint NOT NULL DEFAULT '0',
  `onvif_ptz_enabled` smallint NOT NULL DEFAULT '0',
  `connection_resource_id` int DEFAULT NULL,
  `motion_paused` tinyint(1) NOT NULL DEFAULT '0',
  `last_used` bigint DEFAULT NULL,
  `last_used_by` int DEFAULT NULL,
  `last_watched` bigint DEFAULT NULL,
  `last_watched_by` int DEFAULT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_cams_connection_resource` (`connection_resource_id`),
  KEY `ix_cams_ownuser` (`owner`),
  KEY `fk_cams_last_used_by` (`last_used_by`),
  KEY `fk_cams_last_watched_by` (`last_watched_by`),
  CONSTRAINT `fk_cams_connection_resource` FOREIGN KEY (`connection_resource_id`) REFERENCES `connection_resources` (`id`) ON DELETE CASCADE,
  CONSTRAINT `fk_cams_last_used_by` FOREIGN KEY (`last_used_by`) REFERENCES `users` (`id`) ON DELETE SET NULL,
  CONSTRAINT `fk_cams_last_watched_by` FOREIGN KEY (`last_watched_by`) REFERENCES `users` (`id`) ON DELETE SET NULL,
  CONSTRAINT `fk_cams_ownuser_users` FOREIGN KEY (`owner`) REFERENCES `users` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE `assignments` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `function` varchar(32) NOT NULL,
  `resource_id` int NOT NULL DEFAULT '0',
  `owner_node_id` varchar(64) DEFAULT NULL,
  `generation` bigint NOT NULL DEFAULT '0',
  `expires_at` bigint NOT NULL DEFAULT '0',
  `updated_at` bigint NOT NULL DEFAULT '0',
  `holder` varchar(64) DEFAULT NULL,
  `motion_active` tinyint(1) NOT NULL DEFAULT '0',
  `transfer_node_id` varchar(64) DEFAULT NULL,
  `transfer_expires_at` bigint DEFAULT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_assignments_function_resource` (`function`,`resource_id`),
  KEY `ix_assignments_owner_node_id` (`owner_node_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE `global_settings` (
  `key` varchar(128) NOT NULL,
  `value` json NOT NULL,
  PRIMARY KEY (`key`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE `invitations` (
  `id` int NOT NULL AUTO_INCREMENT,
  `email` varchar(255) NOT NULL,
  `invited_by` int NOT NULL,
  `status` enum('pending','accepted') NOT NULL DEFAULT 'pending',
  `device_type` enum('cams','switches','connections') NOT NULL,
  `device_id` int NOT NULL,
  `invited_at` bigint NOT NULL,
  `responded_at` bigint DEFAULT NULL,
  `recipient_id` int DEFAULT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_invitations_device_email` (`device_type`,`device_id`,`email`),
  UNIQUE KEY `uq_invitations_device_recipient` (`device_type`,`device_id`,`recipient_id`),
  KEY `invited_by` (`invited_by`),
  KEY `ix_invitations_email` (`email`),
  KEY `fk_invitations_recipient` (`recipient_id`),
  CONSTRAINT `fk_invitations_recipient` FOREIGN KEY (`recipient_id`) REFERENCES `users` (`id`) ON DELETE CASCADE,
  CONSTRAINT `invitations_ibfk_2` FOREIGN KEY (`invited_by`) REFERENCES `users` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE `sharings` (
  `id` int NOT NULL AUTO_INCREMENT,
  `uid` int NOT NULL,
  `type` enum('record','stream','device_use') NOT NULL,
  `filename` varchar(255) DEFAULT NULL,
  `updated_at` bigint NOT NULL,
  `added_at` bigint NOT NULL,
  `device_type` enum('cams','switches') NOT NULL,
  `device_id` int NOT NULL,
  PRIMARY KEY (`id`),
  KEY `uid` (`uid`),
  CONSTRAINT `sharings_ibfk_1` FOREIGN KEY (`uid`) REFERENCES `users` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE `favorites` (
  `id` int NOT NULL AUTO_INCREMENT,
  `user_id` int NOT NULL,
  `device_type` varchar(16) NOT NULL,
  `device_id` int NOT NULL,
  `position` int NOT NULL,
  `added_at` bigint NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_favorites_user_device` (`user_id`,`device_type`,`device_id`),
  KEY `ix_favorites_device` (`device_type`,`device_id`),
  CONSTRAINT `favorites_ibfk_1` FOREIGN KEY (`user_id`) REFERENCES `users` (`id`) ON DELETE CASCADE,
  CONSTRAINT `ck_favorites_device_type` CHECK ((`device_type` in (_utf8mb4'cams',_utf8mb4'switches')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE `user_tile_layout` (
  `user_id` int NOT NULL,
  `area` varchar(16) NOT NULL,
  `tile_key` varchar(32) NOT NULL,
  `position` int NOT NULL,
  PRIMARY KEY (`user_id`,`area`,`tile_key`),
  KEY `ix_user_tile_layout_tile` (`area`,`tile_key`),
  CONSTRAINT `user_tile_layout_ibfk_1` FOREIGN KEY (`user_id`) REFERENCES `users` (`id`) ON DELETE CASCADE,
  CONSTRAINT `ck_user_tile_layout_area` CHECK ((`area` in (_utf8mb4'home',_utf8mb4'cams',_utf8mb4'switches',_utf8mb4'connections')))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE `push_settings` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `user_id` int NOT NULL,
  `device_type` enum('cams','switches') NOT NULL,
  `device_id` int NOT NULL,
  `enabled` smallint NOT NULL DEFAULT '1',
  `motion_detection_enabled` smallint NOT NULL DEFAULT '0',
  `motion_min_confidence` float NOT NULL DEFAULT '0.6',
  `motion_min_object_size` float NOT NULL DEFAULT '0.02',
  `motion_detect_person` smallint NOT NULL DEFAULT '1',
  `motion_detect_dog` smallint NOT NULL DEFAULT '1',
  `motion_detect_cat` smallint NOT NULL DEFAULT '1',
  `motion_detect_car` smallint NOT NULL DEFAULT '1',
  `motion_license_plate_ocr` smallint NOT NULL DEFAULT '1',
  `notify_offline` smallint NOT NULL DEFAULT '1',
  `notify_online` smallint NOT NULL DEFAULT '1',
  `notify_state_change` smallint NOT NULL DEFAULT '1',
  `created_at` bigint NOT NULL,
  `updated_at` bigint NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `unique_user_device` (`user_id`,`device_type`,`device_id`),
  KEY `idx_push_settings_user` (`user_id`),
  KEY `idx_push_settings_device` (`device_type`,`device_id`),
  CONSTRAINT `push_settings_ibfk_1` FOREIGN KEY (`user_id`) REFERENCES `users` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE `motion_events` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `cam_id` int NOT NULL,
  `detected_at` bigint NOT NULL,
  `object_type` enum('person','dog','cat','car') NOT NULL,
  `confidence` float NOT NULL,
  `object_size` float NOT NULL,
  `license_plate` varchar(20) DEFAULT NULL,
  `photo_filename` varchar(255) NOT NULL,
  `bbox_x` int DEFAULT NULL,
  `bbox_y` int DEFAULT NULL,
  `bbox_width` int DEFAULT NULL,
  `bbox_height` int DEFAULT NULL,
  `notified_user_ids` text,
  `photo_key` varchar(255) DEFAULT NULL,
  `photo_state` varchar(16) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `idx_motion_events_cam_detected` (`cam_id`,`detected_at`),
  KEY `idx_motion_events_object_type` (`object_type`),
  CONSTRAINT `motion_events_ibfk_1` FOREIGN KEY (`cam_id`) REFERENCES `cams` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE `notification_jobs` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `kind` varchar(32) NOT NULL,
  `device_type` varchar(16) DEFAULT NULL,
  `device_id` int DEFAULT NULL,
  `message` text NOT NULL,
  `photo_key` varchar(255) DEFAULT NULL,
  `payload` json DEFAULT NULL,
  `state` varchar(16) NOT NULL DEFAULT 'pending',
  `attempts` int NOT NULL DEFAULT '0',
  `available_at` bigint NOT NULL,
  `claimed_by` varchar(64) DEFAULT NULL,
  `claimed_generation` bigint DEFAULT NULL,
  `created_at` bigint NOT NULL,
  `updated_at` bigint NOT NULL,
  PRIMARY KEY (`id`),
  KEY `ix_notification_jobs_state_available` (`state`,`available_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

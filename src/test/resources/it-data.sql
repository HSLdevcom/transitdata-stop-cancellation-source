-- DAY0 is replaced with the current date (yyyy-MM-dd) by the test
USE ptDOI4_Community;
INSERT INTO JourneyPattern VALUES (100, 4);
INSERT INTO PointInJourneyPattern VALUES (3, 100, 33, 3), (1, 100, 31, 1), (4, 100, 34, 4), (2, 100, 32, 2);
INSERT INTO JourneyPatternPoint VALUES (31, 1001, NULL), (32, 1002, NULL), (33, 1003, '2099-01-01'), (34, 1004, NULL), (35, 1005, '2001-01-01');
INSERT INTO StopPoint VALUES (9021, N'Ensimmäinen', 31, NULL), (9022, N'Toinen', 32, NULL), (9023, N'Kolmas', 33, NULL), (9024, N'Neljäs', 34, NULL), (9025, N'Lakkautettu', 35, NULL);
INSERT INTO TimedJourneyPattern VALUES (10, 100);
INSERT INTO VehicleJourney VALUES (1, '1900-01-01 07:36:00'), (2, '1900-01-02 01:05:00');
INSERT INTO VehicleJourneyTemplate VALUES (20, 9014001001010000);
INSERT INTO T.KeyVariantValue VALUES (1, 40, '1001'), (2, 40, '1001');
INSERT INTO KeyVariantType VALUES (40, 50);
INSERT INTO KeyType VALUES (50, 'JoreIdentity', 60);
INSERT INTO ObjectType VALUES (60, 'VehicleJourney');
INSERT INTO DirectionOfLine VALUES (9014001001010000, 70);
INSERT INTO Line VALUES (70, 9011001001000000);
-- today, tomorrow night trip, a replaced journey and one outside the 3 day window
INSERT INTO DatedVehicleJourney VALUES
  (5000000000000001, 'DAY0', 10, 1, 20, NULL),
  (5000000000000002, DATEADD(DAY, 1, 'DAY0'), 10, 2, 20, NULL),
  (5000000000000003, 'DAY0', 10, 1, 20, 5000000000000001),
  (5000000000000004, DATEADD(DAY, 9, 'DAY0'), 10, 1, 20, NULL);
USE OMM_Community;
INSERT INTO bulletins (bulletins_id, affected_route_ids, last_modified) VALUES (1, NULL, 'DAY0'), (2, '9011001001000000, 9011009999000000', 'DAY0'), (3, '9011001001000000', 'DAY0');
INSERT INTO bulletin_localized_messages VALUES (1, N'Pysäkki suljettu'), (2, N'Poikkeusreitti'), (3, N'Tuntematon pysäkki');
-- closed stop 9022, an unknown stop, an open stop and an expired deviation
INSERT INTO stop_deviations VALUES (1, 'ACTIVE', 'DAY0', DATEADD(DAY, 5, 'DAY0'), 1), (2, 'ACTIVE', 'DAY0', DATEADD(DAY, 5, 'DAY0'), 1), (3, 'ACTIVE', '2001-01-01', '2001-02-01', 1);
INSERT INTO stop_controls VALUES (1, 'CLOSED', 9022), (1, 'CLOSED', 99999), (2, 'OPEN', 9023), (3, 'CLOSED', 9023);
-- detour between 9021 and 9024, and one with an unknown end stop
INSERT INTO deviation_cases VALUES (1, 2, 'ACTIVE', 'DETOUR', 'DAY0', DATEADD(DAY, 5, 'DAY0'), 'it', 'DAY0'), (2, 3, 'ACTIVE', 'DETOUR', 'DAY0', NULL, 'it', 'DAY0');
INSERT INTO disruption_routes VALUES (1, N'Kiertotie', 'T', NULL, 9021, 9024, 'ACTIVE', 'it', 'DAY0', 1), (2, N'Rikki', 'T', NULL, 9021, 99999, 'ACTIVE', 'it', 'DAY0', 2);

-- Whether requests to the endpoint of an external location are path-style rather than
-- virtual-hosted; null without an endpoint.
ALTER TABLE uc_external_locations ADD COLUMN path_style_access boolean;

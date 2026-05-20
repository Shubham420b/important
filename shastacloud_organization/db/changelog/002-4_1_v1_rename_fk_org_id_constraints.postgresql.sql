--liquibase formatted sql

--changeset dev:002-4_1_v1_rename_fk_org_id_constraints_1
--comment: Drop duplicate fk_org_id constraint on APIKey table
ALTER TABLE public."APIKey" DROP CONSTRAINT fk_org_id;
--rollback ALTER TABLE public."APIKey" ADD CONSTRAINT fk_org_id FOREIGN KEY (org_id) REFERENCES public."Organization" (org_id) MATCH SIMPLE ON UPDATE SET NULL ON DELETE CASCADE;

--changeset dev:002-4_1_v1_rename_fk_org_id_constraints_2
--comment: Add renamed foreign key constraint on APIKey table
ALTER TABLE public."APIKey" ADD CONSTRAINT fk_apikey_org_id
    FOREIGN KEY (org_id) REFERENCES public."Organization" (org_id)
    MATCH SIMPLE ON UPDATE SET NULL ON DELETE CASCADE;
--rollback ALTER TABLE public."APIKey" DROP CONSTRAINT fk_apikey_org_id;

--changeset dev:002-4_1_v1_rename_fk_org_id_constraints_3
--comment: Drop duplicate fk_org_id constraint on Organization table
ALTER TABLE public."Organization" DROP CONSTRAINT fk_org_id;
--rollback ALTER TABLE public."Organization" ADD CONSTRAINT fk_org_id FOREIGN KEY (parent_org_id) REFERENCES public."Organization" (org_id) MATCH SIMPLE ON UPDATE SET NULL ON DELETE CASCADE;

--changeset dev:002-4_1_v1_rename_fk_org_id_constraints_4
--comment: Add renamed foreign key constraint on Organization table
ALTER TABLE public."Organization" ADD CONSTRAINT fk_organization_parent_org_id
    FOREIGN KEY (parent_org_id) REFERENCES public."Organization" (org_id)
    MATCH SIMPLE ON UPDATE SET NULL ON DELETE CASCADE;
--rollback ALTER TABLE public."Organization" DROP CONSTRAINT fk_organization_parent_org_id;

--changeset dev:002-4_1_v1_rename_fk_org_id_constraints_5
--comment: Drop duplicate fk_org_id constraint on Identity table
ALTER TABLE public."Identity" DROP CONSTRAINT fk_org_id;
--rollback ALTER TABLE public."Identity" ADD CONSTRAINT fk_org_id FOREIGN KEY (org_id) REFERENCES public."Organization" (org_id) MATCH SIMPLE ON UPDATE SET NULL ON DELETE CASCADE;

--changeset dev:002-4_1_v1_rename_fk_org_id_constraints_6
--comment: Add renamed foreign key constraint on Identity table
ALTER TABLE public."Identity" ADD CONSTRAINT fk_identity_org_id
    FOREIGN KEY (org_id) REFERENCES public."Organization" (org_id)
    MATCH SIMPLE ON UPDATE SET NULL ON DELETE CASCADE;
--rollback ALTER TABLE public."Identity" DROP CONSTRAINT fk_identity_org_id;

--changeset dev:002-4_1_v1_rename_fk_org_id_constraints_7
--comment: Drop duplicate fk_org_id constraint on enterprise table
ALTER TABLE public.enterprise DROP CONSTRAINT fk_org_id;
--rollback ALTER TABLE public.enterprise ADD CONSTRAINT fk_org_id FOREIGN KEY (org_id) REFERENCES public."Organization" (org_id) MATCH SIMPLE ON UPDATE SET NULL ON DELETE CASCADE;

--changeset dev:002-4_1_v1_rename_fk_org_id_constraints_8
--comment: Add renamed foreign key constraint on enterprise table
ALTER TABLE public.enterprise ADD CONSTRAINT fk_enterprise_org_id
    FOREIGN KEY (org_id) REFERENCES public."Organization" (org_id)
    MATCH SIMPLE ON UPDATE SET NULL ON DELETE CASCADE;
--rollback ALTER TABLE public.enterprise DROP CONSTRAINT fk_enterprise_org_id;
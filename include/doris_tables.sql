-- Tables used by the Actives validation and loading DAGs.
-- The target database is selected by the Airflow connection `doris_default`.

CREATE TABLE IF NOT EXISTS actives_file_validation_audit (
    file_name           VARCHAR(255) NOT NULL,
    status              VARCHAR(24),
    reject_reason       VARCHAR(64),
    region              VARCHAR(64),
    instance_num        VARCHAR(32),
    sequence_num        VARCHAR(64),
    file_timestamp      DATETIME,
    content_sha256      CHAR(64),
    file_size_bytes     BIGINT,
    source_key          VARCHAR(1024),
    destination_key     VARCHAR(1024),
    details             VARCHAR(2000),
    processed_a         DATETIME
)
UNIQUE KEY(file_name)
DISTRIBUTED BY HASH(file_name) BUCKETS 1
PROPERTIES ("replication_num" = "1");

CREATE TABLE IF NOT EXISTS actives_task1_validation_audit (
    check_audit_id       CHAR(64) NOT NULL,
    validation_id        CHAR(64) NOT NULL,
    source_file_key      VARCHAR(1024),
    file_name             VARCHAR(255),
    check_number          INT,
    check_name            VARCHAR(64),
    check_status          VARCHAR(16),
    reason                VARCHAR(64),
    details               VARCHAR(1000),
    dag_run_id            VARCHAR(255),
    checked_at            DATETIME
)
UNIQUE KEY(check_audit_id)
DISTRIBUTED BY HASH(check_audit_id) BUCKETS 1
PROPERTIES ("replication_num" = "1");

CREATE TABLE IF NOT EXISTS actives_file_load_audit (
    file_id                 CHAR(64) NOT NULL,
    source_file_key         VARCHAR(1024),
    file_name               VARCHAR(255),
    sha256                  CHAR(64),
    status                  VARCHAR(24),
    row_count               BIGINT,
    loaded_rows             BIGINT,
    rejected_rows           BIGINT,
    duplicate_rows_dropped  BIGINT,
    superseded_rows         BIGINT,
    dag_run_id              VARCHAR(255),
    started_at              DATETIME,
    completed_at            DATETIME,
    error_message           VARCHAR(2000)
)
UNIQUE KEY(file_id)
DISTRIBUTED BY HASH(file_id) BUCKETS 1
PROPERTIES ("replication_num" = "1");

-- Doris requires UNIQUE KEY columns at the start of the table definition.
-- `iccid` is first while the remaining fields follow the assessment DDL.
CREATE TABLE IF NOT EXISTS raw_actives_daily (
    iccid                          VARCHAR(32) NOT NULL,
    file_name                      VARCHAR(255),
    companyid                      VARCHAR(64),
    companyname                    VARCHAR(255),
    invoicenumber                  VARCHAR(64),
    businessunitname               VARCHAR(255),
    departmentname                 VARCHAR(255),
    costcentername                 VARCHAR(255),
    commercialoffername            VARCHAR(255),
    businessunitlevel              VARCHAR(10),
    businessunittag                VARCHAR(255),
    sharedbalanceused              VARCHAR(50),
    accountnumber                  VARCHAR(64),
    customernumber                 VARCHAR(64),
    msisdn                         VARCHAR(32),
    productstatus                  VARCHAR(50),
    provproducttype                VARCHAR(100),
    activationdate                 VARCHAR(30),
    lastproductstatuschangedate    VARCHAR(30),
    commercialofferdescription     VARCHAR(255),
    lasttrafficdate                VARCHAR(30),
    productid                      VARCHAR(64),
    extramsisdn1                   VARCHAR(32),
    extracreationdate1             VARCHAR(30),
    extramsisdn2                   VARCHAR(32),
    extracreationdate2             VARCHAR(30),
    extramsisdn3                   VARCHAR(32),
    extracreationdate3             VARCHAR(30),
    extramsisdn4                   VARCHAR(32),
    extracreationdate4             VARCHAR(30),
    planname                       VARCHAR(255),
    planstartdate                  VARCHAR(30),
    carriername                    VARCHAR(255),
    cdpplatform                    VARCHAR(100),
    carrieraccountno               VARCHAR(64),
    providername                   VARCHAR(255),
    `type`                         VARCHAR(50),
    profileversion                 VARCHAR(50),
    rateplanname                   VARCHAR(255),
    rateplancodeid                 VARCHAR(64),
    zonetype                       VARCHAR(50),
    whitelistedzones               VARCHAR(500),
    blacklistedzones               VARCHAR(500),
    simbatch                       VARCHAR(100),
    simvendor                      VARCHAR(100),
    simtype                        VARCHAR(50),
    eid                            VARCHAR(64),
    loaded_at                      DATETIME
)
UNIQUE KEY(iccid)
DISTRIBUTED BY HASH(iccid) BUCKETS 8
PROPERTIES ("replication_num" = "1");

CREATE TABLE IF NOT EXISTS raw_actives_daily_rejected (
    file_name                      VARCHAR(1024) NOT NULL,
    row_number                     BIGINT NOT NULL,
    reject_reason                  VARCHAR(64) NOT NULL,
    companyid                      VARCHAR(64),
    companyname                    VARCHAR(255),
    invoicenumber                  VARCHAR(64),
    businessunitname               VARCHAR(255),
    departmentname                 VARCHAR(255),
    costcentername                 VARCHAR(255),
    commercialoffername            VARCHAR(255),
    businessunitlevel              VARCHAR(10),
    businessunittag                VARCHAR(255),
    sharedbalanceused              VARCHAR(50),
    accountnumber                  VARCHAR(64),
    customernumber                 VARCHAR(64),
    msisdn                         VARCHAR(32),
    productstatus                  VARCHAR(50),
    provproducttype                VARCHAR(100),
    activationdate                 VARCHAR(30),
    lastproductstatuschangedate    VARCHAR(30),
    commercialofferdescription     VARCHAR(255),
    lasttrafficdate                VARCHAR(30),
    productid                      VARCHAR(64),
    iccid                          VARCHAR(32),
    extramsisdn1                   VARCHAR(32),
    extracreationdate1             VARCHAR(30),
    extramsisdn2                   VARCHAR(32),
    extracreationdate2             VARCHAR(30),
    extramsisdn3                   VARCHAR(32),
    extracreationdate3             VARCHAR(30),
    extramsisdn4                   VARCHAR(32),
    extracreationdate4             VARCHAR(30),
    planname                       VARCHAR(255),
    planstartdate                  VARCHAR(30),
    carriername                    VARCHAR(255),
    cdpplatform                    VARCHAR(100),
    carrieraccountno               VARCHAR(64),
    providername                   VARCHAR(255),
    `type`                         VARCHAR(50),
    profileversion                 VARCHAR(50),
    rateplanname                   VARCHAR(255),
    rateplancodeid                 VARCHAR(64),
    zonetype                       VARCHAR(50),
    whitelistedzones               VARCHAR(500),
    blacklistedzones               VARCHAR(500),
    simbatch                       VARCHAR(100),
    simvendor                      VARCHAR(100),
    simtype                        VARCHAR(50),
    eid                            VARCHAR(64),
    rejected_at                    DATETIME
)
UNIQUE KEY(file_name, row_number, reject_reason)
DISTRIBUTED BY HASH(file_name) BUCKETS 8
PROPERTIES ("replication_num" = "1");

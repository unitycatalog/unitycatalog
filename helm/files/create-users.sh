#!/bin/sh
# Creates the users listed in the JSON array in $USERS_FILE on the server at $SERVER_URL, signing in
# with the key in $KEY_DIR, and grants CREATE CATALOG to each user with canCreateCatalogs.
set -eo pipefail

apk add --no-cache curl
apk add --no-cache jq
apk add --no-cache uuidgen
apk add --no-cache openssl
apk add --no-cache jwt-cli --repository=https://dl-cdn.alpinelinux.org/alpine/edge/testing/

if [ -f "${KEY_DIR}/private_key.pem" ]; then
  KEY="${KEY_DIR}/private_key.pem"
elif [ -f "${KEY_DIR}/private_key.der" ]; then
  KEY="${KEY_DIR}/private_key.der"
else
  echo "Private key not found in ${KEY_DIR} directory. Exiting."
  exit 1
fi

# The server requires a token type, and the token expires; the wait loop mints a new one on each
# attempt, so it stays valid however long the server takes to start.
mint_token() {
  jwt encode --jti $(uuidgen | tr '[:upper:]' '[:lower:]') --iss internal --sub admin --exp=+1h -P type=SERVICE --alg RS512 --secret "@${KEY}"
}
TOKEN=$(mint_token)

USERS_URL="${SERVER_URL}/api/1.0/unity-control/scim2/Users"

until curl --fail-with-body -H "Authorization: Bearer ${TOKEN}" \
-X GET "${USERS_URL}" \
-H "Content-Type: application/json"
do
    echo "Waiting for Unity Catalog server API to be available..."
    sleep 1
    TOKEN=$(mint_token)
done

METASTORE_ID=$(curl --fail-with-body -H "Authorization: Bearer ${TOKEN}" \
-X GET "${SERVER_URL}/api/2.1/unity-catalog/metastore_summary" \
-H "Content-Type: application/json" | jq -er '.metastore_id')

jq -c '.[]' "${USERS_FILE}" | while IFS= read -r ENTRY
do
    EMAIL=$(printf '%s' "${ENTRY}" | jq -r '.email')
    NAME=$(printf '%s' "${ENTRY}" | jq -r '.name')
    # The list returns one page of users, so look the user up by email.
    FILTER=$(jq -rn --arg email "${EMAIL}" '"emails.value eq \($email | tojson)"')
    USER_EXISTS=$(curl --fail-with-body -sS -G -H "Authorization: Bearer ${TOKEN}" \
        --data-urlencode "filter=${FILTER}" "${USERS_URL}" \
        | jq --arg email "${EMAIL}" 'any(.Resources[]?; .emails[0].value == $email)')
    if [ "${USER_EXISTS}" = true ]
    then
        echo "User ${EMAIL} already exists"
    else
        echo "User ${EMAIL} is being created"
        STATUS=$(curl -sS -o /dev/stderr -w '%{http_code}' -H "Authorization: Bearer ${TOKEN}" \
        -X POST "${USERS_URL}" \
        -H "Content-Type: application/json" \
        -d "$(jq -n --arg name "${NAME}" --arg email "${EMAIL}" '{displayName: $name, emails: [{primary: true, value: $email}]}')")
        case "${STATUS}" in
          200|201) echo "User ${EMAIL} created" ;;
          # The lookup can miss a user that exists, for example one created after it. A conflict on an email
          # that differs only in case needs a MySQL database with a case-insensitive collation, which
          # docs/server/deployment.md says not to use.
          409) echo "User ${EMAIL} already exists" ;;
          *) echo "Creating user ${EMAIL} failed with HTTP ${STATUS}"; exit 1 ;;
        esac
    fi
    if [ "$(printf '%s' "${ENTRY}" | jq '.canCreateCatalogs')" = true ]
    then
        echo "Granting CREATE CATALOG permission to ${EMAIL}"

        curl --fail-with-body -H "Authorization: Bearer ${TOKEN}" \
        -X PATCH "${SERVER_URL}/api/2.1/unity-catalog/permissions/metastore/${METASTORE_ID}" \
        -H "Content-Type: application/json" \
        -d "$(jq -n --arg email "${EMAIL}" '{changes: [{principal: $email, add: ["CREATE CATALOG"]}]}')"
    fi
done

'use strict';

const elasticsearch = require('@elastic/elasticsearch');

const createSearchConfig = require('./create-search-config');
const { ConnectionError, RequestError } = require('@florajs/errors');

// Errors of the Elasticsearch client caused by an unavailable or failing cluster
const UNAVAILABLE_ERRORS = ['ConnectionError', 'NoLivingConnectionsError', 'TimeoutError'];

class DataSource {
    /**
     * @param {flora.Api} api
     * @param {Object} config
     * @param {string} config.node
     * @param {Array} config.nodes
     * @param {number} config.timeout       Request timeout in milliseconds. Defaults to 15000.
     * @param {Object} config._status
     * @param {Object} config.Connection    Used just for testing.
     */
    constructor(api, config) {
        this.api = api;
        this.log = api.log.child({ component: 'datasource-elasticsearch' });
        this.client = new elasticsearch.Client({
            node: config.node,
            nodes: config.nodes,
            requestTimeout: config.timeout ?? 15_000,
            ...(config.Connection && { Connection: config.Connection })
        });
        this.status = config._status;
    }

    /**
     * @param {Object} dsConfig
     */
    prepare(dsConfig) {
        const queryOptions = {};
        if (dsConfig?.boost) {
            queryOptions.boost = dsConfig.boost.split(',');
        }

        if (dsConfig?.field_value_factor) {
            queryOptions.field_value_factor = JSON.parse(dsConfig.field_value_factor);
        }

        dsConfig.queryOptions = queryOptions;
    }

    /**
     * @param {Object} request
     * @returns {Promise<Object>}
     */
    async process(request) {
        const search = createSearchConfig(request);

        if (this.status) {
            this.status.increment('dataSourceQueries');
        }

        this.log.debug({ request, search }, 'datasource-elasticsearch req -> search');
        let response;
        try {
            response = (await this.client.search(search)).body;
        } catch (err) {
            if (err?.meta?.statusCode === 400) {
                /* in order to at least expose some internal information from the elasticsearch error, extract the reason and error
                name and re-throw it as a flora RequestError */
                const elasticsearchErrorName = err.name || 'Unknown error';
                const requestError = new RequestError(elasticsearchErrorName + ' from elasticsearch.');
                requestError.info = { originalError: err };
                throw requestError;
            }
            if (err?.meta?.statusCode >= 500 || UNAVAILABLE_ERRORS.includes(err?.name)) {
                throw new ConnectionError(`Elasticsearch request failed: ${err.message}`, { cause: err });
            }
            throw err;
        }

        if (request._explain) {
            request._explain.elasticsearch = {
                search: JSON.stringify(search),
                took: response.took,
                _shards: response._shards,
                timed_out: response.timed_out
            };
        }

        return {
            data: response?.hits?.hits
                ? response.hits.hits.map(({ _id, _source }) =>
                      /* XXX: API-769 */ flattenObjectKeys({ ..._source, _id })
                  )
                : [],
            totalCount: response.hits.total?.value ?? null
        };
    }

    /**
     * @returns {Promise}
     */
    close() {
        return Promise.resolve();
    }
}

module.exports = DataSource;

function flattenObjectKeys(obj) {
    return Object.entries(obj).reduce(
        (result, [key, value]) => ({
            ...result,
            ...(value !== null && typeof value === 'object' && !Array.isArray(value)
                ? Object.entries(flattenObjectKeys(value)).reduce(
                      (acc, [subKey, subValue]) => ({ ...acc, [`${key}.${subKey}`]: subValue }),
                      {}
                  )
                : { [key]: value })
        }),
        {}
    );
}

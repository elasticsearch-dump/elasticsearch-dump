const http = require('http')
const path = require('path')
const should = require('should')
const Elasticdump = require(path.join(__dirname, '..', 'elasticdump.js'))

const ok = { total: 2, successful: 2, skipped: 0, failed: 0 }
const skipped = { total: 2, successful: 2, skipped: 1, failed: 0 }
// elasticsearch does not count a shard without any available copy as failed
const unavailable = { total: 2, successful: 1, skipped: 0, failed: 0 }
const failed = {
  total: 2,
  successful: 1,
  skipped: 0,
  failed: 1,
  failures: [{ shard: 1, index: 'orders', reason: { type: 'search_context_missing_exception' } }]
}

describe('partial shard results', () => {
  let server, pages, written

  // answers each search with the next of `pages`, then with empty pages
  beforeEach(done => {
    written = []
    server = http.createServer((req, res) => {
      res.setHeader('Content-Type', 'application/json')
      if (req.url === '/') {
        return res.end(JSON.stringify({ version: { number: '8.17.0', build_flavor: 'default' } }))
      }
      const { shards, ids } = pages.shift() || { shards: ok, ids: [] }
      const hits = ids.map(id => ({ _index: 'orders', _id: id, _source: {}, sort: [id] }))
      res.end(JSON.stringify({
        _scroll_id: 'scroll',
        _shards: shards,
        hits: { total: { value: 4, relation: 'eq' }, hits }
      }))
    }).listen(0, '127.0.0.1', done)
  })

  afterEach(done => { server.close(done) })

  const dump = (options, callback) => {
    const input = `http://127.0.0.1:${server.address().port}`
    const output = '/dev/null'
    const dumper = new Elasticdump({
      input: input + '/orders', output, overwrite: true, type: 'data', limit: 2, offset: 0, size: -1, scrollTime: '1m', toLog: false, ...options
    })
    dumper.output.set = (data, limit, offset, cb) => {
      written.push(...data.map(({ _id }) => _id))
      cb(null, data.length)
    }
    dumper.on('error', () => {})
    dumper.dump(callback)
  }

  const cases = {
    'a shard fails on the first search': [{ shards: failed, ids: ['1', '2'] }],
    'a shard is unavailable on the first search': [{ shards: unavailable, ids: ['1', '2'] }],
    'a shard fails on a later page': [{ shards: ok, ids: ['1', '2'] }, { shards: failed, ids: ['3'] }],
    'a shard fails on the last page': [{ shards: ok, ids: ['1', '2'] }, { shards: failed, ids: [] }]
  }

  for (const [name, responses] of Object.entries(cases)) {
    for (const options of [{}, { searchAfter: true }, { 'support-big-int': true }]) {
      it(`stops with an error when ${name} ${JSON.stringify(options)}`, done => {
        pages = [...responses]
        dump(options, err => {
          should(err).be.an.Error()
          err.message.should.containEql('1 of 2 shards')
          done()
        })
      })
    }

    it(`keeps the documents it got when ${name} with --ignore-errors`, done => {
      pages = [...responses]
      dump({ 'ignore-errors': true }, err => {
        should(err).be.null()
        written.should.eql(responses.flatMap(({ ids }) => ids))
        done()
      })
    })
  }

  it('does not treat skipped shards as missing', done => {
    pages = [{ shards: skipped, ids: ['1', '2'] }, { shards: ok, ids: ['3', '4'] }]
    dump({}, err => {
      should(err).be.null()
      written.should.eql(['1', '2', '3', '4'])
      done()
    })
  })
})

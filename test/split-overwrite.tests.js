const fs = require('fs')
const os = require('os')
const path = require('path')
const zlib = require('zlib')
const should = require('should')
const Elasticdump = require(path.join(__dirname, '..', 'elasticdump.js'))

describe('split output files that already exist', () => {
  let dir

  beforeEach(() => { dir = fs.mkdtempSync(path.join(os.tmpdir(), 'elasticdump-')) })
  afterEach(() => { fs.rmSync(dir, { recursive: true }) })

  // writes 5 documents, 2 per file
  const dump = (prefix, options, callback) => {
    const input = path.join(dir, 'input.json')
    const line = i => JSON.stringify({ _id: `${i}`, _source: { a: i } })
    const content = [1, 2, 3, 4, 5].map(line).join('\n')
    fs.writeFileSync(input, options.fsCompress ? zlib.gzipSync(content) : content)
    const dumper = new Elasticdump({
      input, output: `${prefix}${path.join(dir, 'out.json')}`, type: 'data', limit: 1, offset: 0, fileSize: -1, maxRows: 2, csvFirstRowAsHeaders: true, toLog: false, ...options
    })
    dumper.on('error', () => {})
    dumper.dump(callback)
  }

  for (const prefix of ['', 'csv://']) {
    for (const fsCompress of [false, true]) {
      const first = `out.split-0.json${fsCompress ? '.gz' : ''}`
      const name = `${prefix}${first}`

      it(`writes ${name} when it does not exist`, done => {
        dump(prefix, { fsCompress }, err => {
          should(err).be.null()
          fs.readdirSync(dir).filter(file => file.startsWith('out.split-')).should.have.length(3)
          done()
        })
      })

      it(`keeps an existing ${name}`, done => {
        fs.writeFileSync(path.join(dir, first), 'old')
        dump(prefix, { fsCompress }, err => {
          should(err).be.an.Error()
          err.message.should.containEql(`${first}\` already exists`)
          fs.readFileSync(path.join(dir, first), 'utf8').should.equal('old')
          done()
        })
      })

      it(`replaces an existing ${name} with --overwrite`, done => {
        fs.writeFileSync(path.join(dir, first), 'old')
        dump(prefix, { fsCompress, overwrite: true }, err => {
          should(err).be.null()
          fs.readFileSync(path.join(dir, first), 'utf8').should.not.equal('old')
          done()
        })
      })
    }
  }
})

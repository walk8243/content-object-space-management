package xyz.walk8243.cosm.ingestion.repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import xyz.walk8243.cosm.ingestion.domain.Space;

@Repository
@RequiredArgsConstructor
public class SpaceRepository {

	private final JdbcClient jdbcClient;

	public List<Space> findAll() {
		return jdbcClient.sql("""
						SELECT id, slug, name, max_storage_bytes, created_at, updated_at
						FROM spaces
						ORDER BY created_at ASC, slug ASC
						""")
				.query(this::mapSpace)
				.list();
	}

	public Optional<Space> findById(UUID id) {
		return jdbcClient.sql("""
						SELECT id, slug, name, max_storage_bytes, created_at, updated_at
						FROM spaces
						WHERE id = :id
						""")
				.param("id", id)
				.query(this::mapSpace)
				.optional();
	}

	public void insert(Space space) {
		jdbcClient.sql("""
						INSERT INTO spaces (id, slug, name, max_storage_bytes, created_at, updated_at)
						VALUES (:id, :slug, :name, :maxStorageBytes, :createdAt, :updatedAt)
						""")
				.param("id", space.id())
				.param("slug", space.slug())
				.param("name", space.name())
				.param("maxStorageBytes", space.maxStorageBytes(), Types.BIGINT)
				.param("createdAt", OffsetDateTime.from(space.createdAt().atOffset(ZoneOffset.UTC)))
				.param("updatedAt", OffsetDateTime.from(space.updatedAt().atOffset(ZoneOffset.UTC)))
				.update();
	}

	private Space mapSpace(ResultSet rs, int rowNum) throws SQLException {
		return new Space(
				rs.getObject("id", UUID.class),
				rs.getString("slug"),
				rs.getString("name"),
				rs.getObject("max_storage_bytes", Long.class),
				rs.getObject("created_at", OffsetDateTime.class).toInstant(),
				rs.getObject("updated_at", OffsetDateTime.class).toInstant()
		);
	}

}
